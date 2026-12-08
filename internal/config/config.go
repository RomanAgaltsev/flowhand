package config

import (
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/knadh/koanf/parsers/yaml"
	"github.com/knadh/koanf/providers/confmap"
	"github.com/knadh/koanf/providers/env/v2"
	"github.com/knadh/koanf/providers/file"
	"github.com/knadh/koanf/providers/posflag"
	"github.com/knadh/koanf/v2"
	"github.com/spf13/pflag"
)

// Config is the fully resolved application configuration.
type Config struct {
	Env     string `koanf:"env"` // dev, staging, prod
	Version string `koanf:"version"`
	HTTP    HTTP   `koanf:"http"`
	DB      DB     `koanf:"db"`
	Redis   Redis  `koanf:"redis"`
	Cache   Cache  `koanf:"cache"`
	Obs     Obs    `koanf:"obs"`
	Worker  Worker `koanf:"worker"`
}

// HTTP holds the HTTP server settings.
type HTTP struct {
	Addr            string        `koanf:"addr"`
	ShutdownTimeout time.Duration `koanf:"shutdown_timeout"`
}

// DB holds the PostgreSQL connection-pool settings.
type DB struct {
	DSN             string        `koanf:"dsn"`
	MaxConns        int32         `koanf:"max_conns"`
	MinConns        int32         `koanf:"min_conns"`
	MaxConnLifetime time.Duration `koanf:"max_conn_lifetime"`
}

// Redis holds the idempotency-cache connection settings. The timeouts are the
// backstop behind the submit path's own per-call budget.
type Redis struct {
	Addr         string        `koanf:"addr"`
	DialTimeout  time.Duration `koanf:"dial_timeout"`
	ReadTimeout  time.Duration `koanf:"read_timeout"`
	WriteTimeout time.Duration `koanf:"write_timeout"`
	PoolTimeout  time.Duration `koanf:"pool_timeout"`
}

// Cache holds the read-side task-view cache settings. TTL bounds MEMORY,
// not staleness: only terminal views are cached and those cannot go stale.
type Cache struct {
	Capacity int           `koanf:"capacity"`
	TTL      time.Duration `koanf:"ttl"`
}

// Obs holds the logging, tracing and metrics settings.
type Obs struct {
	LogLevel     string `koanf:"log_level"`
	LogFormat    string `koanf:"log_format"`    // json or text
	OTLPEndpoint string `koanf:"otlp_endpoint"` // host:port, gRPC
	ServiceName  string `koanf:"service_name"`
}

// Worker holds the settings used to register task handlers at startup.
type Worker struct {
	DefaultCap     int           `koanf:"default_cap"`
	DefaultTimeout time.Duration `koanf:"default_timeout"`
	DevOnly        bool          `koanf:"dev_only"`
}

// Load resolves configuration from defaults, an optional YAML file, environment
// variables and flags, in ascending order of precedence.
func Load(path string, flags *pflag.FlagSet) (*Config, error) {
	k := koanf.New(".")

	// 1. Defaults (lowest precedence).
	err := k.Load(confmap.Provider(map[string]any{
		"env":                    "dev",
		"version":                "dev",
		"http.addr":              ":8080",
		"http.shutdown_timeout":  "10s",
		"db.dsn":                 "",
		"db.max_conns":           10,
		"db.min_conns":           2,
		"db.max_conn_lifetime":   "1h", // never 0: pgxpool reads that as "expire immediately"
		"redis.addr":             "localhost:6379",
		"redis.dial_timeout":     "250ms",
		"redis.read_timeout":     "100ms",
		"redis.write_timeout":    "100ms",
		"redis.pool_timeout":     "100ms",
		"cache.capacity":         10000,
		"cache.ttl":              "5m",
		"obs.log_level":          "info",
		"obs.log_format":         "json",
		"obs.otlp_endpoint":      "localhost:4317",
		"obs.service_name":       "flowhand",
		"worker.default_cap":     4,
		"worker.default_timeout": "1m",
		"worker.dev_only":        false,
	}, "."), nil)
	if err != nil {
		return nil, err
	}

	// 2. Config file (only when a path is given).
	if path != "" {
		if err := k.Load(file.Provider(path), yaml.Parser()); err != nil {
			return nil, fmt.Errorf("load config file %q: %w", path, err)
		}
	}

	// 3. Environment: FLOWHAND_HTTP_ADDR -> http.addr
	if err := k.Load(env.Provider(".", env.Opt{
		Prefix: "FLOWHAND_",
		TransformFunc: func(key, value string) (string, any) {
			key = strings.ToLower(strings.TrimPrefix(key, "FLOWHAND_"))
			// Only the first underscore separates section from key:
			// OBS_LOG_FORMAT -> obs.log_format, not obs.log.format.
			if i := strings.Index(key, "_"); i >= 0 {
				key = key[:i] + "." + key[i+1:]
			}
			return key, value
		},
	}), nil); err != nil {
		return nil, err
	}

	// 4. Flags (highest precedence), supplied by cobra.
	if flags != nil {
		if err := k.Load(posflag.ProviderWithValue(
			flags, ".", k,
			func(key, value string) (string, any) {
				key = strings.ReplaceAll(key, "-", "_")
				m := map[string]string{
					"env":               "env",
					"version":           "version",
					"addr":              "http.addr",
					"shutdown_timeout":  "http.shutdown_timeout",
					"dsn":               "db.dsn",
					"max_conns":         "db.max_conns",
					"min_conns":         "db.min_conns",
					"max_conn_lifetime": "db.max_conn_lifetime",
					"log_level":         "obs.log_level",
					"log_format":        "obs.log_format",
					"otlp_endpoint":     "obs.otlp_endpoint",
					"service_name":      "obs.service_name",
				}
				if dst, ok := m[key]; ok {
					return dst, value
				}
				return "", value // ignore unknown flags
			},
		), nil); err != nil {
			return nil, err
		}
	}

	// 5. Materialize.
	maxConns := k.Int("db.max_conns")
	if maxConns < 1 || maxConns > math.MaxInt32 {
		return nil, fmt.Errorf("db.max_conns out of range: %d", maxConns)
	}
	minConns := k.Int("db.min_conns")
	if minConns < 0 || minConns > math.MaxInt32 {
		return nil, fmt.Errorf("db.min_conns out of range: %d", minConns)
	}

	return &Config{
		Env:     k.String("env"),
		Version: k.String("version"),
		HTTP: HTTP{
			Addr:            k.String("http.addr"),
			ShutdownTimeout: k.Duration("http.shutdown_timeout"),
		},
		DB: DB{
			DSN:             k.String("db.dsn"),
			MaxConns:        int32(maxConns),
			MinConns:        int32(minConns),
			MaxConnLifetime: k.Duration("db.max_conn_lifetime"),
		},
		Redis: Redis{
			Addr:         k.String("redis.addr"),
			DialTimeout:  k.Duration("redis.dial_timeout"),
			ReadTimeout:  k.Duration("redis.read_timeout"),
			WriteTimeout: k.Duration("redis.write_timeout"),
			PoolTimeout:  k.Duration("redis.pool_timeout"),
		},
		Cache: Cache{
			Capacity: k.Int("cache.capacity"),
			TTL:      k.Duration("cache.ttl"),
		},
		Obs: Obs{
			LogLevel:     k.String("obs.log_level"),
			LogFormat:    k.String("obs.log_format"),
			OTLPEndpoint: k.String("obs.otlp_endpoint"),
			ServiceName:  k.String("obs.service_name"),
		},
		Worker: Worker{
			DefaultCap:     k.Int("worker.default_cap"),
			DefaultTimeout: k.Duration("worker.default_timeout"),
			DevOnly:        k.Bool("worker.dev_only"),
		},
	}, nil
}
