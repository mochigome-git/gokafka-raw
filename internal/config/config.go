package config

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/joho/godotenv"
)

// MetricConfig represents a metric configuration row
type MetricConfig struct {
	ID              int
	TenantID        string
	DeviceID        string
	Method          string // "realtime", "fast", "event", "hour"
	IntervalSeconds int
	BucketLevel     string // "second", "minute", etc.
	IsActive        bool
	IsRealtime      bool
}

// Config holds all configuration values
type Config struct {
	// PostgreSQL / Supabase
	DBHost            string
	DBPort            string
	DBUser            string
	DBPassword        string
	DBName            string
	DBURL             string
	DBCACert          string
	DBSchema          string
	DBTable           string
	DBRealtimeTable   string
	DBForeignKey      string
	DBForeignKeyCheck string
	DBSupabaseKey     string
	DBRealtimeURL     string

	// How metric config changes are picked up:
	//   "poll" (default)    re-read the config table every ConfigPollSeconds
	//   "postgres_changes"  also subscribe to Realtime postgres_changes
	//                       (keeps the Supabase Realtime WAL poller running;
	//                       the table must be in supabase_realtime)
	ConfigWatchMode   string
	ConfigPollSeconds int

	// Kafka
	KafkaBrokers []string
	KafkaTopic   string
	KafkaCACert  string
	KafkaCert    string // optional client cert
	KafkaKey     string // optional client key

	// WebSocket: comma-separated browser origins allowed to connect.
	// Empty (default) = allow all, the previous behavior.
	WSAllowedOrigins []string
}

func LoadConfig(ctx context.Context) *Config {
	// Load .env if exists
	_ = godotenv.Load() // ignore error, fallback to env vars

	cfg := &Config{
		DBHost:     os.Getenv("SUPABASE_DB_HOST"),
		DBPort:     os.Getenv("SUPABASE_DB_PORT"),
		DBUser:     os.Getenv("SUPABASE_DB_USER"),
		DBPassword: os.Getenv("SUPABASE_DB_PASSWORD"),
		DBName:     os.Getenv("SUPABASE_DB_NAME"),
		DBCACert:   os.Getenv("SUPABASE_CA_CERT"),
		DBTable:    os.Getenv("SUPABASE_TABLE"),

		// Realtime function
		DBSchema:          os.Getenv("SUPABASE_REALTIME_SCHEMA"),
		DBRealtimeTable:   os.Getenv("SUPABASE_REALTIME_TABLE"),
		DBForeignKey:      os.Getenv("SUPABASE_REALTIME_FOREIGN_KEY"),
		DBForeignKeyCheck: os.Getenv("SUPABASE_FOREIGN_KEY_CHECK"),
		DBSupabaseKey:     os.Getenv("SUPABASE_KEY"),
		DBRealtimeURL:     os.Getenv("SUPABASE_URL"),

		ConfigWatchMode:   envOr("SUPABASE_CONFIG_WATCH", "poll"),
		ConfigPollSeconds: envIntOr("SUPABASE_CONFIG_POLL_SECONDS", 10),

		KafkaBrokers: strings.Split(os.Getenv("KAFKA_BROKER"), ","),
		KafkaTopic:   os.Getenv("KAFKA_TOPIC"),
		KafkaCACert:  os.Getenv("KAFKA_CA_CERT"),
		KafkaCert:    os.Getenv("KAFKA_CLIENT_CERT"),
		KafkaKey:     os.Getenv("KAFKA_CLIENT_KEY"),

		WSAllowedOrigins: splitNonEmpty(os.Getenv("WS_ALLOWED_ORIGINS")),
	}

	// Build DB URL if not provided
	if cfg.DBURL == "" {
		cfg.DBURL = fmt.Sprintf(
			"postgresql://%s@%s:%s/%s?sslmode=verify-full",
			userInfo(cfg.DBUser, cfg.DBPassword), cfg.DBHost, cfg.DBPort, cfg.DBName,
		)
	}

	return cfg
}

// userInfo renders "user:password" for the DB URL. Characters such as
// @ / ? # in the password used to break URL parsing; they are now
// percent-encoded (the driver decodes them back, so the password the DB
// sees is unchanged). If a value already contains '%' it is assumed to
// be pre-encoded and is passed through exactly as before.
func userInfo(user, password string) string {
	if strings.Contains(user, "%") || strings.Contains(password, "%") {
		return user + ":" + password
	}
	return url.UserPassword(user, password).String()
}

func splitNonEmpty(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func envIntOr(key string, def int) int {
	if n, err := strconv.Atoi(strings.TrimSpace(os.Getenv(key))); err == nil && n > 0 {
		return n
	}
	return def
}
