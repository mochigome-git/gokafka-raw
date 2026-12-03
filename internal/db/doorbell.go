// db/doorbell.go

package db

import (
	"context"
	"fmt"
	"math/rand"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

// =====================================================================
// Realtime doorbell trigger
// =====================================================================

var realtimeSetupDone sync.Map // map[string]struct{}

type socketFlagEntry struct {
	enabled  bool
	expireAt time.Time
}

var (
	socketFlagCache    sync.Map // map[string]socketFlagEntry
	socketFlagCacheTTL = 60 * time.Second
)

const cleanupEveryNInserts = 100

var uuidRe = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// StartCacheEviction runs a background goroutine that removes expired
// entries from socketFlagCache every 5 minutes.
// Call this once at startup (e.g. from main or NewDBManager).
// FIX #2: prevents socketFlagCache from growing forever with stale device entries.
func StartCacheEviction(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(5 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				now := time.Now()
				socketFlagCache.Range(func(k, v any) bool {
					if v.(socketFlagEntry).expireAt.Before(now) {
						socketFlagCache.Delete(k)
					}
					return true
				})
			}
		}
	}()
}

func ringDoorbell(ctx context.Context, pool *pgxpool.Pool, deviceID string, logger *zap.SugaredLogger) {
	if deviceID == "" {
		return
	}
	// deviceID comes from the Kafka payload and is interpolated into DDL
	// below (table name, policy literal). Only UUIDs can ever pass the
	// '::uuid' cast in setupDoorbellTable, so rejecting anything else up
	// front loses nothing and closes the SQL-injection path.
	if !uuidRe.MatchString(deviceID) {
		logger.Warnw("doorbell: device_id is not a UUID, skipping", "device_id", deviceID)
		return
	}

	enabled, err := isSocketEnabled(ctx, pool, deviceID)
	if err != nil {
		logger.Warnw("doorbell: failed to check socket flag, skipping",
			"device_id", deviceID, "error", err)
		return
	}
	if !enabled {
		return
	}

	safeDeviceID := strings.ToLower(strings.ReplaceAll(deviceID, "-", "_"))
	tableName := fmt.Sprintf("device.realtime_%s", safeDeviceID)

	if _, alreadyDone := realtimeSetupDone.Load(deviceID); !alreadyDone {
		if err := setupDoorbellTable(ctx, pool, tableName, safeDeviceID, deviceID, logger); err != nil {
			logger.Errorw("doorbell setup failed — will retry on next message",
				"device_id", deviceID, "table", tableName, "error", err)
			return
		}
		realtimeSetupDone.Store(deviceID, struct{}{})
	}

	if _, err := pool.Exec(ctx, fmt.Sprintf(`INSERT INTO %s (inserted) VALUES (TRUE)`, tableName)); err != nil {
		logger.Errorw("failed to insert realtime trigger — clearing setup cache for retry",
			"table", tableName, "error", err)
		realtimeSetupDone.Delete(deviceID)
		return
	}

	if rand.Intn(cleanupEveryNInserts) == 0 {
		cleanupSQL := fmt.Sprintf(`
            DELETE FROM %s
            WHERE id NOT IN (SELECT id FROM %s ORDER BY id DESC LIMIT 1000)
        `, tableName, tableName)
		if _, err := pool.Exec(ctx, cleanupSQL); err != nil {
			logger.Warnw("doorbell: cleanup failed", "table", tableName, "error", err)
		}
	}
}

func isSocketEnabled(ctx context.Context, pool *pgxpool.Pool, deviceID string) (bool, error) {
	if v, ok := socketFlagCache.Load(deviceID); ok {
		entry := v.(socketFlagEntry)
		if time.Now().Before(entry.expireAt) {
			return entry.enabled, nil
		}
		// Expired — fall through to re-query and let eviction goroutine clean up
	}

	var enabled bool
	err := pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM public.metric_method_config
			WHERE device_id = $1 AND is_realtime_socket = TRUE
		)
	`, deviceID).Scan(&enabled)

	if err != nil {
		return false, err
	}

	socketFlagCache.Store(deviceID, socketFlagEntry{
		enabled:  enabled,
		expireAt: time.Now().Add(socketFlagCacheTTL),
	})
	return enabled, nil
}

func InvalidateSocketFlagCache(deviceID string) {
	socketFlagCache.Delete(deviceID)
}

func setupDoorbellTable(ctx context.Context, pool *pgxpool.Pool, tableName, safeDeviceID, deviceID string, logger *zap.SugaredLogger) error {
	if _, err := pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS device`); err != nil {
		return fmt.Errorf("ensure schema: %w", err)
	}
	logger.Infow("doorbell: schema ok", "table", tableName)

	createSQL := fmt.Sprintf(`
        CREATE TABLE IF NOT EXISTS %s (
            id         BIGSERIAL PRIMARY KEY,
            inserted   BOOLEAN DEFAULT TRUE,
            created_at TIMESTAMPTZ DEFAULT NOW()
        )
    `, tableName)
	if _, err := pool.Exec(ctx, createSQL); err != nil {
		return fmt.Errorf("create table: %w", err)
	}
	logger.Infow("doorbell: table ok", "table", tableName)

	rlsSQL := fmt.Sprintf(`
        ALTER TABLE %s ENABLE ROW LEVEL SECURITY;

        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_policies
                WHERE schemaname = 'device'
                  AND tablename  = 'realtime_%s'
                  AND policyname = 'doorbell_read_authorized'
            ) THEN
                CREATE POLICY doorbell_read_authorized
                ON %s
                FOR SELECT TO authenticated
                USING (
                    EXISTS (
                        SELECT 1
                        FROM public.metric_method_config c
                        WHERE c.device_id = '%s'::uuid
                          AND has_permission(c.tenant_id, 'dashboards', 'view')
                    )
                );
            END IF;
        END
        $$;
    `, tableName, safeDeviceID, tableName, deviceID)
	if _, err := pool.Exec(ctx, rlsSQL); err != nil {
		return fmt.Errorf("setup RLS: %w", err)
	}
	logger.Infow("doorbell: RLS ok", "table", tableName)

	// Doorbell tables are delivered via Realtime Broadcast (realtime.send from a
	// DB trigger), not postgres_changes. Do NOT add them to supabase_realtime:
	// that makes the WAL poller decode them again. The CREATE TABLE event
	// trigger normally attaches the broadcast trigger; call it here as well so
	// pre-existing tables are covered. Skipped if the function isn't deployed.
	bcSQL := fmt.Sprintf(`
        DO $$
        BEGIN
            IF to_regprocedure('device.attach_doorbell_broadcast(text)') IS NOT NULL THEN
                PERFORM device.attach_doorbell_broadcast('realtime_%s');
            END IF;
        END
        $$;
    `, safeDeviceID)
	if _, err := pool.Exec(ctx, bcSQL); err != nil {
		logger.Warnw("doorbell: attach broadcast trigger failed", "table", tableName, "err", err)
	} else {
		logger.Infow("doorbell: broadcast trigger ok", "table", tableName)
	}

	logger.Infow("doorbell table set up", "table", tableName)
	return nil
}

// Deprecated: use ringDoorbell via the standard insert paths instead.
func InsertRealtimeTrigger(ctx context.Context, pool *pgxpool.Pool, deviceID string, logger *zap.SugaredLogger) error {
	if deviceID == "" {
		return fmt.Errorf("deviceID is required")
	}
	ringDoorbell(ctx, pool, deviceID, logger)
	return nil
}
