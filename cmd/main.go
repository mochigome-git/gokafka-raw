package main

import (
	"context"
	"net/http"
	"os"
	"time"

	_ "go.uber.org/automaxprocs"
	"go.uber.org/zap"

	"gokafka-raw/internal/app"
	"gokafka-raw/internal/config"
	"gokafka-raw/internal/db"
	"gokafka-raw/internal/monitor"
	"gokafka-raw/internal/realtime"
)

// healthcheck probes the local /health endpoint and returns the process
// exit code. Used by the Docker HEALTHCHECK: the distroless image has no
// curl or shell, so the binary checks itself (`/app/main --healthcheck`).
func healthcheck() int {
	c := &http.Client{Timeout: 3 * time.Second}
	resp, err := c.Get("http://127.0.0.1:8080/health")
	if err != nil {
		return 1
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}

func main() {
	// Must run before anything else: no config, DB or Kafka in this mode.
	if len(os.Args) > 1 && os.Args[1] == "--healthcheck" {
		os.Exit(healthcheck())
	}

	logger, _ := zap.NewProduction(zap.AddStacktrace(zap.FatalLevel))
	defer logger.Sync()
	sugar := logger.Sugar()

	ctx := context.Background()
	cfg := config.LoadConfig(ctx)

	// --- Initialize DBManager ---
	dbMgr, err := db.NewDBManager(ctx, cfg, sugar)
	if err != nil {
		sugar.Fatalw("failed to create DBManager", "error", err)
	}
	defer dbMgr.Shutdown()
	dbMgr.StartAutoReconnect(ctx)

	// FIX #2: start background eviction for socketFlagCache so stale
	// device entries don't accumulate in memory indefinitely.
	db.StartCacheEviction(ctx)

	// --- Initialize Realtime Service ---
	rtSvc, err := app.StartRealtimeApp(ctx, cfg, sugar)
	if err != nil {
		sugar.Fatalw("failed to run realtime app", "error", err)
	}
	defer rtSvc.Shutdown()

	// --- Initialize Realtime Hub ---
	app.StartWebsocketApp(ctx, cfg, sugar)
	hub := realtime.NewHub(sugar)

	// --- Start Health Check ---
	monitor.StartHealthCheck(dbMgr, rtSvc, sugar, hub, ":8080")

	// --- Run Kafka consumer app (blocking) ---
	app.StartKafkaApp(ctx, dbMgr, cfg, sugar, rtSvc, hub)
}
