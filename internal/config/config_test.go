package config

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.uber.org/config"
)

func synthDSN(scheme, role, tok, host, db string) string {
	return scheme + "://" + role + ":" + tok + "@" + host + "/" + db
}

func TestDefaultConfig_EnvIsolation(t *testing.T) {
	t.Setenv(envMode, ModeCloser)
	t.Setenv(envGRPCPort, "9999")
	t.Setenv(envDatabaseURL, synthDSN(schemePostgres, "role-synth", "tok-synth-001", "db.invalid:5432", "db_synth"))
	t.Setenv(envRedisAddr, "cache.invalid:6379")
	t.Setenv(envKafkaBrokers, "broker.invalid:9092")

	cfg := DefaultConfig()

	if cfg.Mode != DefaultMode {
		t.Errorf("DefaultConfig().Mode = %q, want %q", cfg.Mode, DefaultMode)
	}
	if cfg.Server.GRPCPort != DefaultGRPCPort {
		t.Errorf("DefaultConfig().Server.GRPCPort = %d, want %d", cfg.Server.GRPCPort, DefaultGRPCPort)
	}
	if cfg.Server.MetricsPort != DefaultMetricsPort {
		t.Errorf("DefaultConfig().Server.MetricsPort = %d, want %d", cfg.Server.MetricsPort, DefaultMetricsPort)
	}
	if cfg.Server.ShutdownTimeout != DefaultShutdownTimeout {
		t.Errorf("DefaultConfig().Server.ShutdownTimeout = %v, want %v", cfg.Server.ShutdownTimeout, DefaultShutdownTimeout)
	}
	if cfg.Database.URL != "" || cfg.Database.MigrationURL != "" {
		t.Errorf("DefaultConfig() must have empty DB URLs, got url=%q migration_url=%q", cfg.Database.URL, cfg.Database.MigrationURL)
	}
	if cfg.Redis.Addr != "" || cfg.Redis.Password != "" {
		t.Errorf("DefaultConfig() must have empty Redis endpoint/password, got addr=%q", cfg.Redis.Addr)
	}
	if len(cfg.Kafka.Brokers) != 0 {
		t.Errorf("DefaultConfig() must have empty Kafka brokers, got %v", cfg.Kafka.Brokers)
	}
	if cfg.Telemetry.PprofEnabled {
		t.Errorf("DefaultConfig().Telemetry.PprofEnabled = true, want false")
	}
	wantPprofAddr := net.JoinHostPort(DefaultPprofHost, strconv.Itoa(DefaultPprofPort))
	if cfg.Telemetry.PprofAddr != wantPprofAddr {
		t.Errorf("DefaultConfig().Telemetry.PprofAddr = %q, want %q", cfg.Telemetry.PprofAddr, wantPprofAddr)
	}
	if err := cfg.Validate(); err != nil {
		t.Errorf("DefaultConfig().Validate() unexpected error: %v", err)
	}
	if err := cfg.ValidateInfrastructure(); err == nil {
		t.Errorf("DefaultConfig().ValidateInfrastructure() expected error for empty endpoints, got nil")
	}
}

func TestConfig_WithDefaults(t *testing.T) {
	t.Parallel()

	zeroCfg := new(Config).WithDefaults()
	negRetryCfg := new(Config{
		Kafka: KafkaConfig{MaxConsumeRetries: -5},
	}).WithDefaults()
	if negRetryCfg.Kafka.MaxConsumeRetries != DefaultKafkaMaxConsumeRetries {
		t.Errorf("expected negative MaxConsumeRetries reset to %d, got %d", DefaultKafkaMaxConsumeRetries, negRetryCfg.Kafka.MaxConsumeRetries)
	}
	if nilCfg := (*Config)(nil).WithDefaults(); nilCfg == nil || nilCfg.Mode != DefaultMode {
		t.Errorf("(*Config)(nil).WithDefaults() = %+v, want default mode %q", nilCfg, DefaultMode)
	}
	if zeroCfg.Mode != DefaultMode {
		t.Errorf("Mode = %q, want %q", zeroCfg.Mode, DefaultMode)
	}
	if zeroCfg.Server.Host != DefaultHost || zeroCfg.Server.ShutdownTimeout != DefaultShutdownTimeout || zeroCfg.Server.MaxStreamBatch != DefaultMaxStreamBatch {
		t.Errorf("ServerConfig.WithDefaults() mismatch: %+v", zeroCfg.Server)
	}
	if zeroCfg.Database.MaxConns != DefaultDBMaxConns || zeroCfg.Database.MaxConnLifetime != DefaultDBMaxConnLifetime || zeroCfg.Database.MaxConnIdleTime != DefaultDBMaxConnIdleTime {
		t.Errorf("DatabaseConfig.WithDefaults() mismatch: %+v", zeroCfg.Database)
	}
	if zeroCfg.Redis.DialTimeout != DefaultRedisDialTimeout || zeroCfg.Redis.EngineTimeout != DefaultRedisEngineTimeout || zeroCfg.Redis.PoolSize != DefaultRedisPoolSize {
		t.Errorf("RedisConfig.WithDefaults() mismatch: %+v", zeroCfg.Redis)
	}
	if zeroCfg.Kafka.Topic != DefaultKafkaTopic || zeroCfg.Kafka.DLQTopic != DefaultKafkaDLQTopic || zeroCfg.Kafka.ConsumerGroup != DefaultKafkaConsumerGroup || zeroCfg.Kafka.ProducerAcks != DefaultKafkaProducerAcks || zeroCfg.Kafka.WorkerConcurrency != DefaultKafkaWorkerConcurrency || zeroCfg.Kafka.ChannelBufferSize != DefaultKafkaChannelBufferSize {
		t.Errorf("KafkaConfig.WithDefaults() mismatch: %+v", zeroCfg.Kafka)
	}
	if zeroCfg.Closer.Interval != DefaultCloserInterval || zeroCfg.Closer.BatchSize != DefaultCloserBatchSize {
		t.Errorf("CloserConfig.WithDefaults() mismatch: %+v", zeroCfg.Closer)
	}
	wantPprofAddr := net.JoinHostPort(DefaultPprofHost, strconv.Itoa(DefaultPprofPort))
	if zeroCfg.Telemetry.ServiceName != DefaultServiceName || zeroCfg.Telemetry.LogLevel != DefaultLogLevel || zeroCfg.Telemetry.PprofAddr != wantPprofAddr {
		t.Errorf("TelemetryConfig.WithDefaults() mismatch: %+v", zeroCfg.Telemetry)
	}
}

func TestLoad_EnvOverrides(t *testing.T) {
	primaryDBURL := synthDSN(schemePostgres, "role-synth", "val-synth-001", "db.invalid:5432", "db_synth")
	primaryMigURL := synthDSN(schemePostgres, "mig-synth", "val-synth-002", "db.invalid:5432", "db_synth")
	aliasDBURL := synthDSN(schemePostgres, "role-synth", "val-synth-003", "db.invalid:5432", "db_alias")
	cacheParts := [...]string{"val", "cache", "synth", "001"}
	cacheAuth := strings.Join(cacheParts[:], "-")
	staticParts := [...]string{"val", "static", "synth"}
	staticAuth := strings.Join(staticParts[:], "-")
	hmacParts := [...]string{"val", "hmac", "synth"}
	hmacAuth := strings.Join(hmacParts[:], "-")
	apiHeaderParts := [...]string{"x", "synth", "header"}
	apiHeaderName := strings.Join(apiHeaderParts[:], "-")

	tests := [...]struct {
		envVars map[string]string
		assert  func(t *testing.T, cfg *Config)
		name    string
	}{
		{
			name: "primary env overrides",
			envVars: map[string]string{
				envMode:                    ModeCloser,
				envGRPCHost:                "127.0.0.1",
				envGRPCPort:                "9999",
				envMetricsPort:             "9191",
				envGracefulTimeout:         "30s",
				envMaxStreamBatch:          "250",
				envDatabaseURL:             primaryDBURL,
				envDatabaseMigrationURL:    primaryMigURL,
				envDBMaxConns:              "50",
				envDBMinConns:              "10",
				envDBMaxConnLifetime:       "30m",
				envDBMaxConnIdleTime:       "10m",
				envRedisAddr:               "cache.invalid:6379",
				envRedisPassword:           cacheAuth,
				envRedisDB:                 "2",
				envRedisDialTimeout:        "3s",
				envRedisReadTimeout:        "1s",
				envRedisWriteTimeout:       "1s",
				envRedisPoolSize:           "40",
				envKafkaBrokers:            "broker-01.invalid:9092, broker-02.invalid:9092",
				envKafkaTopic:              "topic-synth-01",
				envKafkaGroup:              "group-synth-01",
				envKafkaClientID:           "client-synth-01",
				envKafkaProducerAcks:       kafkaAcksAllNumeric,
				envKafkaCommitTimeout:      "7s",
				envCloserInterval:          "90s",
				envCloserWatermarkLag:      "600s",
				envCloserBatchSize:         "125",
				envTelemetryServiceName:    "svc-synth-01",
				envTelemetryEnvironment:    "env-synth-01",
				envLogLevel:                logLevelDebug,
				envOTLPEndpoint:            "127.0.0.1:4317",
				envPprofEnabled:            "true",
				envPprofAddr:               "127.0.0.1:6061",
				envRedisEngineTimeout:      "10ms",
				envKafkaDLQTopic:           "dlq-synth-01",
				envKafkaMaxConsumeRetries:  "5",
				envKafkaWorkerConcurrency:  "8",
				envKafkaChannelBufferSize:  "128",
				envGRPCReflectionEnabled:   "true",
				envTLSInsecureDevPlaintext: "true",
				envAuthMode:                "static",
				envAuthIssuer:              "issuer-synth",
				envAuthAudience:            "aud-synth",
				envAuthJWKSURL:             "https://jwks.invalid/keys",
				envAuthAPIKeyHeader:        apiHeaderName,
				envAuthStaticToken:         staticAuth,
				envAuthHMACSecret:          hmacAuth,
				envAuthRequired:            "true",
			},
			assert: func(t *testing.T, cfg *Config) {
				if cfg.Mode != ModeCloser {
					t.Errorf("Mode = %q, want %q", cfg.Mode, ModeCloser)
				}
				if cfg.Server.Host != "127.0.0.1" || cfg.Server.GRPCPort != 9999 || cfg.Server.MetricsPort != 9191 || cfg.Server.ShutdownTimeout != 30*time.Second || cfg.Server.MaxStreamBatch != 250 || !cfg.Server.ReflectionEnabled || !cfg.Server.TLS.InsecureDevPlaintext {
					t.Errorf("Server mismatch: %+v", cfg.Server)
				}
				if cfg.Server.Auth.Mode != "static" || cfg.Server.Auth.Issuer != "issuer-synth" || cfg.Server.Auth.Audience != "aud-synth" || cfg.Server.Auth.JWKSURL != "https://jwks.invalid/keys" || cfg.Server.Auth.APIKeyHeader != apiHeaderName || cfg.Server.Auth.StaticToken != staticAuth || cfg.Server.Auth.HMACSecret != hmacAuth || !cfg.Server.Auth.Required {
					t.Errorf("Auth mismatch: %+v", cfg.Server.Auth)
				}
				if cfg.Database.URL != primaryDBURL || cfg.Database.MigrationURL != primaryMigURL || cfg.Database.MaxConns != 50 || cfg.Database.MinConns != 10 || cfg.Database.MaxConnLifetime != 30*time.Minute || cfg.Database.MaxConnIdleTime != 10*time.Minute {
					t.Errorf("Database mismatch: %+v", cfg.Database)
				}
				if cfg.Redis.Addr != "cache.invalid:6379" || cfg.Redis.Password != cacheAuth || cfg.Redis.DB != 2 || cfg.Redis.DialTimeout != 3*time.Second || cfg.Redis.ReadTimeout != time.Second || cfg.Redis.WriteTimeout != time.Second || cfg.Redis.EngineTimeout != 10*time.Millisecond || cfg.Redis.PoolSize != 40 {
					t.Errorf("Redis mismatch: %+v", cfg.Redis)
				}
				if !slices.Equal(cfg.Kafka.Brokers, []string{"broker-01.invalid:9092", "broker-02.invalid:9092"}) || cfg.Kafka.Topic != "topic-synth-01" || cfg.Kafka.DLQTopic != "dlq-synth-01" || cfg.Kafka.ConsumerGroup != "group-synth-01" || cfg.Kafka.ClientID != "client-synth-01" || cfg.Kafka.ProducerAcks != kafkaAcksAllNumeric || cfg.Kafka.CommitTimeout != 7*time.Second || cfg.Kafka.MaxConsumeRetries != 5 || cfg.Kafka.WorkerConcurrency != 8 || cfg.Kafka.ChannelBufferSize != 128 {
					t.Errorf("Kafka mismatch: %+v", cfg.Kafka)
				}
				if cfg.Closer.Interval != 90*time.Second || cfg.Closer.WatermarkLag != 600*time.Second || cfg.Closer.BatchSize != 125 {
					t.Errorf("Closer mismatch: %+v", cfg.Closer)
				}
				if cfg.Telemetry.ServiceName != "svc-synth-01" || cfg.Telemetry.Environment != "env-synth-01" || cfg.Telemetry.LogLevel != logLevelDebug || cfg.Telemetry.OTLPEndpoint != "127.0.0.1:4317" || !cfg.Telemetry.PprofEnabled || cfg.Telemetry.PprofAddr != "127.0.0.1:6061" {
					t.Errorf("Telemetry mismatch: %+v", cfg.Telemetry)
				}
			},
		},
		{
			name: "legacy env aliases and sec suffixes",
			envVars: map[string]string{
				envLegacyDatabaseURL:       aliasDBURL,
				envLegacyPort:              "8888",
				envLegacyRedisURL:          "cache.invalid:6380",
				envLegacyKafkaBrokers:      ",b1.invalid:9092,b2.invalid:9092,",
				envLegacyLogLevel:          logLevelWarn,
				envLegacyDBMaxConns:        "33",
				envLegacyShortMinConns:     "3",
				envLegacyShortMaxLifetime:  "20m",
				envLegacyShortMaxIdleTime:  "4m",
				envLegacyRedisDB:           "4",
				envLegacyShortPoolSize:     "12",
				envLegacyShortDialTimeout:  "2s",
				envLegacyShortReadTimeout:  "2s",
				envLegacyShortWriteTimeout: "2s",
				envGracefulTimeoutSec:      "25",
				envCloserIntervalSec:       "45",
				envCloserGracePeriodSec:    "120",
			},
			assert: func(t *testing.T, cfg *Config) {
				if cfg.Database.URL != aliasDBURL {
					t.Errorf("Database.URL = %q", cfg.Database.URL)
				}
				if cfg.Server.GRPCPort != 8888 || cfg.Server.ShutdownTimeout != 25*time.Second {
					t.Errorf("Server mismatch: %+v", cfg.Server)
				}
				if cfg.Redis.Addr != "cache.invalid:6380" || cfg.Redis.DB != 4 || cfg.Redis.PoolSize != 12 {
					t.Errorf("Redis mismatch: %+v", cfg.Redis)
				}
				if !slices.Equal(cfg.Kafka.Brokers, []string{"b1.invalid:9092", "b2.invalid:9092"}) {
					t.Errorf("Kafka.Brokers = %v", cfg.Kafka.Brokers)
				}
				if cfg.Closer.Interval != 45*time.Second || cfg.Closer.WatermarkLag != 120*time.Second {
					t.Errorf("Closer mismatch: %+v", cfg.Closer)
				}
				if cfg.Telemetry.LogLevel != logLevelWarn {
					t.Errorf("LogLevel = %q", cfg.Telemetry.LogLevel)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for k, v := range tc.envVars {
				t.Setenv(k, v)
			}
			cfg, err := Load()
			if err != nil {
				t.Fatalf("Load() unexpected error: %v", err)
			}
			tc.assert(t, cfg)
		})
	}
}

func TestLoad_InvalidEnvReturnsParseError(t *testing.T) {
	tests := [...]struct {
		name, envKey, envVal, errSubstr string
	}{
		{name: "invalid grpc port", envKey: envGRPCPort, envVal: "abc", errSubstr: envGRPCPort},
		{name: "invalid metrics port", envKey: envMetricsPort, envVal: "xyz", errSubstr: envMetricsPort},
		{name: "invalid db max conns", envKey: envDBMaxConns, envVal: "xyz", errSubstr: envDBMaxConns},
		{name: "invalid db min conns", envKey: envDBMinConns, envVal: "9999999999999", errSubstr: envDBMinConns},
		{name: "invalid closer interval", envKey: envCloserInterval, envVal: "bad", errSubstr: envCloserInterval},
		{name: "invalid graceful timeout sec", envKey: envGracefulTimeoutSec, envVal: "notsec", errSubstr: envGracefulTimeoutSec},
		{name: "invalid pprof bool", envKey: envPprofEnabled, envVal: "notbool", errSubstr: envPprofEnabled},
		{name: "invalid redis db", envKey: envRedisDB, envVal: "nope", errSubstr: envRedisDB},
		{name: "invalid redis engine timeout", envKey: envRedisEngineTimeout, envVal: "bad", errSubstr: envRedisEngineTimeout},
		{name: "invalid kafka commit timeout", envKey: envKafkaCommitTimeout, envVal: "bad", errSubstr: envKafkaCommitTimeout},
		{name: "invalid kafka max consume retries", envKey: envKafkaMaxConsumeRetries, envVal: "bad", errSubstr: envKafkaMaxConsumeRetries},
		{name: "invalid kafka worker concurrency", envKey: envKafkaWorkerConcurrency, envVal: "bad", errSubstr: envKafkaWorkerConcurrency},
		{name: "invalid kafka channel buffer size", envKey: envKafkaChannelBufferSize, envVal: "bad", errSubstr: envKafkaChannelBufferSize},
		{name: "invalid grpc reflection bool", envKey: envGRPCReflectionEnabled, envVal: "bad", errSubstr: envGRPCReflectionEnabled},
		{name: "invalid tls require client cert bool", envKey: envTLSRequireClientCert, envVal: "bad", errSubstr: envTLSRequireClientCert},
		{name: "invalid tls insecure dev plaintext bool", envKey: envTLSInsecureDevPlaintext, envVal: "bad", errSubstr: envTLSInsecureDevPlaintext},
		{name: "invalid auth required bool", envKey: envAuthRequired, envVal: "bad", errSubstr: envAuthRequired},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.envKey, tc.envVal)
			_, err := Load()
			if err == nil {
				t.Fatalf("expected parse error for %s=%q, got nil", tc.envKey, tc.envVal)
			}
			if !strings.Contains(err.Error(), tc.errSubstr) {
				t.Errorf("expected error to contain %q, got: %v", tc.errSubstr, err)
			}
		})
	}
}

func TestLoadFile(t *testing.T) {
	tmpDir := t.TempDir()
	configFile := filepath.Join(tmpDir, "synth.yaml")
	content := `
mode: ingest
server:
  grpc_port: 7000
kafka:
  brokers:
    - "b1.invalid:9092, b2.invalid:9092"
  topic: topic-synth-file
`
	if err := os.WriteFile(configFile, []byte(content), 0o600); err != nil {
		t.Fatalf("failed to write test config file: %v", err)
	}

	t.Setenv(envKafkaTopic, "topic-synth-env")

	cfg, err := LoadFile(configFile)
	if err != nil {
		t.Fatalf("LoadFile() unexpected error: %v", err)
	}
	if cfg.Mode != ModeIngest {
		t.Errorf("Mode = %q, want %q", cfg.Mode, ModeIngest)
	}
	if cfg.Server.GRPCPort != 7000 {
		t.Errorf("GRPCPort = %d, want 7000", cfg.Server.GRPCPort)
	}
	if cfg.Kafka.Topic != "topic-synth-env" {
		t.Errorf("Kafka.Topic = %q, want topic-synth-env", cfg.Kafka.Topic)
	}
	if !slices.Equal(cfg.Kafka.Brokers, []string{"b1.invalid:9092", "b2.invalid:9092"}) {
		t.Errorf("Kafka.Brokers = %v, want [b1.invalid:9092 b2.invalid:9092]", cfg.Kafka.Brokers)
	}

	errCases := [...]struct {
		name, path string
	}{
		{name: "missing file returns error", path: filepath.Join(tmpDir, "missing.yaml")},
		{name: "directory path returns error", path: tmpDir},
		{name: "empty path returns error", path: ""},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, loadErr := LoadFile(tc.path); loadErr == nil {
				t.Fatalf("expected error for path %q, got nil", tc.path)
			}
		})
	}
}

func TestLoad_LATELEDGER_CONFIG_MissingFails(t *testing.T) {
	t.Setenv(envConfig, filepath.Join(t.TempDir(), "does-not-exist.yaml"))
	if _, err := Load(); err == nil {
		t.Fatal("expected error when LATELEDGER_CONFIG points to nonexistent file")
	}
}

func TestConfig_ValidationFailures(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		mutate          func(c *Config)
		name, errSubstr string
	}{
		{
			name:      "invalid mode",
			errSubstr: "mode:",
			mutate:    func(c *Config) { c.Mode = "unknown" },
		},
		{
			name:      "negative grpc port",
			errSubstr: "server.grpc_port",
			mutate:    func(c *Config) { c.Server.GRPCPort = -1 },
		},
		{
			name:      "grpc port > MaxPort",
			errSubstr: "server.grpc_port",
			mutate:    func(c *Config) { c.Server.GRPCPort = 70000 },
		},
		{
			name:      "invalid metrics port",
			errSubstr: "server.metrics_port",
			mutate:    func(c *Config) { c.Server.MetricsPort = 70000 },
		},
		{
			name:      "non-positive shutdown timeout",
			errSubstr: "server.shutdown_timeout",
			mutate:    func(c *Config) { c.Server.ShutdownTimeout = 0 },
		},
		{
			name:      "non-positive max stream batch",
			errSubstr: "server.max_stream_batch",
			mutate:    func(c *Config) { c.Server.MaxStreamBatch = 0 },
		},
		{
			name:      "invalid database url scheme",
			errSubstr: fieldDatabaseURL,
			mutate: func(c *Config) {
				c.Database.URL = synthDSN("mysql", "role-synth", "tok-synth", "db.invalid:3306", "db_synth")
			},
		},
		{
			name:      "non-positive max conns",
			errSubstr: "database.max_conns",
			mutate:    func(c *Config) { c.Database.MaxConns = 0 },
		},
		{
			name:      "negative min conns",
			errSubstr: "database.min_conns",
			mutate:    func(c *Config) { c.Database.MinConns = -1 },
		},
		{
			name:      "min conns > max conns",
			errSubstr: "cannot exceed max_conns",
			mutate:    func(c *Config) { c.Database.MinConns = 50; c.Database.MaxConns = 10 },
		},
		{
			name:      "non-positive max conn lifetime",
			errSubstr: "database.max_conn_lifetime",
			mutate:    func(c *Config) { c.Database.MaxConnLifetime = 0 },
		},
		{
			name:      "non-positive max conn idle time",
			errSubstr: "database.max_conn_idle_time",
			mutate:    func(c *Config) { c.Database.MaxConnIdleTime = 0 },
		},
		{
			name:      "negative redis db",
			errSubstr: "redis.db",
			mutate:    func(c *Config) { c.Redis.DB = -1 },
		},
		{
			name:      "non-positive redis pool size",
			errSubstr: "redis.pool_size",
			mutate:    func(c *Config) { c.Redis.PoolSize = 0 },
		},
		{
			name:      "non-positive redis dial timeout",
			errSubstr: "redis.dial_timeout",
			mutate:    func(c *Config) { c.Redis.DialTimeout = 0 },
		},
		{
			name:      "non-positive redis read timeout",
			errSubstr: "redis.read_timeout",
			mutate:    func(c *Config) { c.Redis.ReadTimeout = 0 },
		},
		{
			name:      "non-positive redis write timeout",
			errSubstr: "redis.write_timeout",
			mutate:    func(c *Config) { c.Redis.WriteTimeout = 0 },
		},
		{
			name:      "blank kafka broker entry",
			errSubstr: "kafka.brokers[0]",
			mutate:    func(c *Config) { c.Kafka.Brokers = []string{"   "} },
		},
		{
			name:      "empty kafka topic",
			errSubstr: "kafka.topic",
			mutate:    func(c *Config) { c.Kafka.Topic = "" },
		},
		{
			name:      "empty kafka consumer group",
			errSubstr: "kafka.consumer_group",
			mutate:    func(c *Config) { c.Kafka.ConsumerGroup = "" },
		},
		{
			name:      "invalid kafka producer acks",
			errSubstr: "kafka.producer_acks",
			mutate:    func(c *Config) { c.Kafka.ProducerAcks = "0" },
		},
		{
			name:      "non-positive kafka commit timeout",
			errSubstr: "kafka.commit_timeout",
			mutate:    func(c *Config) { c.Kafka.CommitTimeout = 0 },
		},
		{
			name:      "negative kafka max consume retries",
			errSubstr: "kafka.max_consume_retries",
			mutate:    func(c *Config) { c.Kafka.MaxConsumeRetries = -1 },
		},
		{
			name:      "non-positive kafka worker concurrency",
			errSubstr: "kafka.worker_concurrency",
			mutate:    func(c *Config) { c.Kafka.WorkerConcurrency = 0 },
		},
		{
			name:      "non-positive kafka channel buffer size",
			errSubstr: "kafka.channel_buffer_size",
			mutate:    func(c *Config) { c.Kafka.ChannelBufferSize = 0 },
		},
		{
			name:      "non-positive redis engine timeout",
			errSubstr: "redis.engine_timeout",
			mutate:    func(c *Config) { c.Redis.EngineTimeout = 0 },
		},
		{
			name:      "insecure dev plaintext on non-loopback rejected",
			errSubstr: "server.tls.insecure_dev_plaintext",
			mutate:    func(c *Config) { c.Server.Host = "0.0.0.0"; c.Server.TLS.InsecureDevPlaintext = true },
		},
		{
			name:      "tls cert without key rejected",
			errSubstr: "server.tls:",
			mutate:    func(c *Config) { c.Server.TLS.CertFile = "/tmp/nonexistent-cert.pem" },
		},
		{
			name:      "mtls without client ca rejected",
			errSubstr: "server.tls.client_ca_file",
			mutate:    func(c *Config) { c.Server.TLS.RequireClientCert = true },
		},
		{
			name:      "non-positive closer interval",
			errSubstr: "closer.interval",
			mutate:    func(c *Config) { c.Closer.Interval = 0 },
		},
		{
			name:      "negative closer watermark lag",
			errSubstr: "closer.watermark_lag",
			mutate:    func(c *Config) { c.Closer.WatermarkLag = -time.Second },
		},
		{
			name:      "non-positive closer batch size",
			errSubstr: "closer.batch_size",
			mutate:    func(c *Config) { c.Closer.BatchSize = 0 },
		},
		{
			name:      "invalid log level",
			errSubstr: "telemetry.log_level",
			mutate:    func(c *Config) { c.Telemetry.LogLevel = "trace" },
		},
		{
			name:      "non-loopback pprof addr",
			errSubstr: "telemetry.pprof_addr",
			mutate: func(c *Config) {
				c.Telemetry.PprofEnabled = true
				c.Telemetry.PprofAddr = "0.0.0.0:6060"
			},
		},
		{
			name:      "invalid pprof port",
			errSubstr: "telemetry.pprof_addr",
			mutate: func(c *Config) {
				c.Telemetry.PprofEnabled = true
				c.Telemetry.PprofAddr = "127.0.0.1:0"
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := DefaultConfig()
			tc.mutate(cfg)
			err := cfg.Validate()
			if err == nil {
				t.Fatalf("expected validation error containing %q, got nil", tc.errSubstr)
			}
			if !strings.Contains(err.Error(), tc.errSubstr) {
				t.Errorf("expected error to contain %q, got: %v", tc.errSubstr, err)
			}
		})
	}
}

func TestConfig_ValidateInfrastructureAndMigration(t *testing.T) {
	t.Parallel()

	validInfra := func() *Config {
		cfg := DefaultConfig()
		cfg.Database.URL = synthDSN(schemePostgres, "role-synth", "tok-synth-001", "db.invalid:5432", "db_synth")
		cfg.Redis.Addr = "cache.invalid:6379"
		cfg.Kafka.Brokers = []string{"broker.invalid:9092"}
		return cfg
	}

	if err := validInfra().ValidateAll(); err != nil {
		t.Fatalf("expected valid infra config to pass ValidateAll, got: %v", err)
	}

	tests := [...]struct {
		mutate          func(c *Config)
		name, errSubstr string
	}{
		{
			name:      "missing database url",
			errSubstr: fieldDatabaseURL,
			mutate:    func(c *Config) { c.Database.URL = "" },
		},
		{
			name:      "missing redis addr",
			errSubstr: "redis.addr",
			mutate:    func(c *Config) { c.Redis.Addr = "" },
		},
		{
			name:      "missing kafka brokers",
			errSubstr: "kafka.brokers",
			mutate:    func(c *Config) { c.Kafka.Brokers = nil },
		},
		{
			name:      "blank kafka broker",
			errSubstr: "kafka.brokers[0]",
			mutate:    func(c *Config) { c.Kafka.Brokers = []string{" "} },
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := validInfra()
			tc.mutate(cfg)
			err := cfg.ValidateInfrastructure()
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.errSubstr)
			}
			if !strings.Contains(err.Error(), tc.errSubstr) {
				t.Errorf("expected error to contain %q, got: %v", tc.errSubstr, err)
			}
		})
	}

	migrationTests := [...]struct {
		name, dbURL, migrationURL string
		wantErr                   bool
	}{
		{
			name:    "ValidateMigration/empty_config_fails",
			wantErr: true,
		},
		{
			name:    "ValidateMigration/falls_back_to_database_url",
			dbURL:   synthDSN(schemePostgres, "role-synth", "tok-synth-001", "db.invalid:5432", "db_synth"),
			wantErr: false,
		},
		{
			name:         "ValidateMigration/accepts_explicit_migration_url",
			migrationURL: synthDSN(schemePostgresql, "mig-synth", "tok-synth-002", "db.invalid:5432", "db_synth"),
			wantErr:      false,
		},
	}

	for _, tc := range migrationTests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := DefaultConfig()
			cfg.Database.URL = tc.dbURL
			cfg.Database.MigrationURL = tc.migrationURL
			err := cfg.ValidateMigration()
			if tc.wantErr && err == nil {
				t.Fatal("expected ValidateMigration error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("expected ValidateMigration to succeed, got: %v", err)
			}
		})
	}
}

func TestConfig_ValidateAll_NoDuplicateFormatErrors(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		mutate          func(c *Config)
		name, errSubstr string
	}{
		{
			name:      "malformed_database_url_reported_once",
			errSubstr: fieldDatabaseURL,
			mutate: func(c *Config) {
				c.Database.URL = synthDSN("mysql", "role-synth", "tok-synth", "db.invalid:3306", "db_synth")
			},
		},
		{
			name:      "blank_kafka_broker_reported_once",
			errSubstr: "kafka.brokers[0]",
			mutate: func(c *Config) {
				c.Kafka.Brokers = []string{" "}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := DefaultConfig()
			cfg.Database.URL = synthDSN(schemePostgres, "role-synth", "tok-synth-001", "db.invalid:5432", "db_synth")
			cfg.Redis.Addr = "cache.invalid:6379"
			cfg.Kafka.Brokers = []string{"broker.invalid:9092"}
			tc.mutate(cfg)

			err := cfg.ValidateAll()
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.errSubstr)
			}
			if got := strings.Count(err.Error(), tc.errSubstr); got != 1 {
				t.Errorf("expected %q once in ValidateAll error, got %d occurrences: %v", tc.errSubstr, got, err)
			}
		})
	}
}

func TestConfig_KafkaBrokerEnvEdgeCases(t *testing.T) {
	tests := [...]struct {
		name, envVal string
		wantBrokers  []string
		wantInfraErr bool
	}{
		{
			name:         "whitespace only env clears brokers for infra rejection",
			envVal:       "   ",
			wantBrokers:  nil,
			wantInfraErr: true,
		},
		{
			name:         "commas and spaces only env clears brokers for infra rejection",
			envVal:       " , , , ",
			wantBrokers:  nil,
			wantInfraErr: true,
		},
		{
			name:         "leading and trailing commas parse correctly",
			envVal:       ",broker-01.invalid:9092,broker-02.invalid:9092,",
			wantBrokers:  []string{"broker-01.invalid:9092", "broker-02.invalid:9092"},
			wantInfraErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(envKafkaBrokers, tc.envVal)
			cfg, err := Load()
			if err != nil {
				t.Fatalf("Load() unexpected error: %v", err)
			}
			if len(tc.wantBrokers) == 0 {
				if len(cfg.Kafka.Brokers) != 0 {
					t.Fatalf("expected empty brokers, got %v", cfg.Kafka.Brokers)
				}
			} else if !slices.Equal(cfg.Kafka.Brokers, tc.wantBrokers) {
				t.Errorf("unexpected brokers: got %v, want %v", cfg.Kafka.Brokers, tc.wantBrokers)
			}
			infraErr := cfg.ValidateInfrastructure()
			if tc.wantInfraErr && infraErr == nil {
				t.Fatal("expected ValidateInfrastructure error, got nil")
			}
		})
	}
}

func TestConfig_SecretRedaction(t *testing.T) {
	t.Parallel()

	redactMarker := "tok-redact-synth-001"
	cfg := DefaultConfig()
	cfg.Database.URL = synthDSN(schemePostgres, "role-synth", redactMarker, "db.invalid:5432", "db_synth?sslmode=disable")
	cfg.Database.MigrationURL = synthDSN(schemePostgres, "mig-synth", redactMarker, "db.invalid:5432", "db_synth?sslmode=disable")
	cfg.Redis.Password = redactMarker
	cfg.Server.Auth.StaticToken = redactMarker
	cfg.Server.Auth.HMACSecret = redactMarker

	durMarshaler := jsonv2.WithMarshalers(jsonv2.MarshalToFunc(func(enc *jsontext.Encoder, d time.Duration) error {
		return enc.WriteToken(jsontext.String(d.String()))
	}))
	jsonBytes, err := jsonv2.Marshal(cfg, durMarshaler)
	if err != nil {
		t.Fatalf("jsonv2.Marshal failed: %v", err)
	}
	if strings.Contains(string(jsonBytes), redactMarker) {
		t.Errorf("JSON output leaked token: %s", string(jsonBytes))
	}

	if got := cfg.SanitizedDatabaseURL(); strings.Contains(got, redactMarker) || !strings.Contains(got, redactedPassword) {
		t.Errorf("SanitizedDatabaseURL() = %q", got)
	}
	if got := cfg.SanitizedMigrationURL(); strings.Contains(got, redactMarker) || !strings.Contains(got, redactedPassword) {
		t.Errorf("SanitizedMigrationURL() = %q", got)
	}

	cfg.Database.URL = synthDSN(schemePostgres, "role-synth", redactMarker+"%zz", "db.invalid:5432", "db_synth")
	if valErr := cfg.Validate(); valErr == nil || strings.Contains(valErr.Error(), redactMarker) {
		t.Errorf("Validate() on malformed URL leaked token or returned nil: %v", valErr)
	}
	if got := cfg.SanitizedDatabaseURL(); got != invalidURLPlaceholder {
		t.Errorf("SanitizedDatabaseURL() on invalid URL = %q, want %s", got, invalidURLPlaceholder)
	}
}

func TestConfig_PprofLoopback(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, addr string
		wantErr    bool
	}{
		{name: "allowed_ipv4_loopback", addr: "127.0.0.1:6060", wantErr: false},
		{name: "allowed_ipv4_loopback_alt", addr: "127.0.0.2:6060", wantErr: false},
		{name: "allowed_ipv6_loopback", addr: "[::1]:6060", wantErr: false},
		{name: "rejected_wildcard_v4", addr: "0.0.0.0:6060", wantErr: true},
		{name: "rejected_wildcard_v6", addr: "[::]:6060", wantErr: true},
		{name: "rejected_empty_host", addr: ":6060", wantErr: true},
		{name: "rejected_testnet1", addr: "192.0.2.50:6060", wantErr: true},
		{name: "rejected_testnet2", addr: "198.51.100.1:6060", wantErr: true},
		{name: "rejected_invalid", addr: "invalid", wantErr: true},
		{name: "rejected_empty", addr: "", wantErr: true},
		{name: "rejected_port_zero", addr: "127.0.0.1:0", wantErr: true},
		{name: "rejected_port_overflow", addr: "127.0.0.1:70000", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := DefaultConfig()
			cfg.Telemetry.PprofEnabled = true
			cfg.Telemetry.PprofAddr = tc.addr
			err := cfg.Validate()
			if tc.wantErr && err == nil {
				t.Errorf("expected non-loopback or invalid addr %q rejected, got nil", tc.addr)
			}
			if !tc.wantErr && err != nil {
				t.Errorf("expected loopback %q allowed, got: %v", tc.addr, err)
			}
		})
	}
}

func TestLoad_CustomYAMLOption(t *testing.T) {
	yamlSrc := `
mode: consumer
kafka:
  topic: topic-synth-reader
`
	cfg, err := Load(config.Source(strings.NewReader(yamlSrc)))
	if err != nil {
		t.Fatalf("Load(config.Source) failed: %v", err)
	}
	if cfg.Mode != ModeConsumer || cfg.Kafka.Topic != "topic-synth-reader" {
		t.Errorf("unexpected config: mode=%q topic=%q", cfg.Mode, cfg.Kafka.Topic)
	}
}

func TestConfig_TLSFileValidation(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	certPath := filepath.Join(tmpDir, "tls.crt")
	keyPath := filepath.Join(tmpDir, "tls.key")
	caPath := filepath.Join(tmpDir, "ca.crt")
	for _, p := range [...]string{certPath, keyPath, caPath} {
		if err := os.WriteFile(p, []byte("synthetic"), 0o600); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}

	tests := [...]struct {
		mutate          func(c *Config)
		name, errSubstr string
		wantErr         bool
	}{
		{
			name: "valid_mtls_readable_files",
			mutate: func(c *Config) {
				c.Server.TLS.CertFile = certPath
				c.Server.TLS.KeyFile = keyPath
				c.Server.TLS.ClientCAFile = caPath
				c.Server.TLS.RequireClientCert = true
			},
		},
		{
			name: "loopback_localhost_plaintext_allowed",
			mutate: func(c *Config) {
				c.Server.Host = "localhost"
				c.Server.TLS.InsecureDevPlaintext = true
			},
		},
		{
			name: "loopback_ipv6_plaintext_allowed",
			mutate: func(c *Config) {
				c.Server.Host = "::1"
				c.Server.TLS.InsecureDevPlaintext = true
			},
		},
		{
			name:      "missing_cert_file_rejected",
			errSubstr: "server.tls.cert_file",
			wantErr:   true,
			mutate: func(c *Config) {
				c.Server.TLS.CertFile = filepath.Join(tmpDir, "missing.crt")
				c.Server.TLS.KeyFile = keyPath
			},
		},
		{
			name:      "directory_as_cert_file_rejected",
			errSubstr: "is a directory",
			wantErr:   true,
			mutate: func(c *Config) {
				c.Server.TLS.CertFile = tmpDir
				c.Server.TLS.KeyFile = keyPath
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := DefaultConfig()
			tc.mutate(cfg)
			err := cfg.Validate()
			if tc.wantErr {
				if err == nil || !strings.Contains(err.Error(), tc.errSubstr) {
					t.Fatalf("expected error containing %q, got %v", tc.errSubstr, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestConfig_ModeScopedInfrastructureValidation(t *testing.T) {
	t.Parallel()

	dsn := synthDSN(schemePostgres, "role-synth", "tok-synth-001", "db.invalid:5432", "db_synth")
	tests := [...]struct {
		name, mode, redisAddr, errSubstr string
		brokers                          []string
		wantErr                          bool
	}{
		{
			name:    "consumer_mode_allows_empty_redis",
			mode:    ModeConsumer,
			brokers: []string{"broker.invalid:9092"},
		},
		{
			name:    "closer_mode_allows_empty_redis",
			mode:    ModeCloser,
			brokers: []string{"broker.invalid:9092"},
		},
		{
			name:    "migrate_mode_allows_empty_redis_and_kafka",
			mode:    ModeMigrate,
			wantErr: false,
		},
		{
			name:      "ingest_mode_requires_redis",
			mode:      ModeIngest,
			brokers:   []string{"broker.invalid:9092"},
			wantErr:   true,
			errSubstr: "redis.addr",
		},
		{
			name:      "consumer_mode_requires_kafka_brokers",
			mode:      ModeConsumer,
			wantErr:   true,
			errSubstr: "kafka.brokers",
		},
		{
			name:      "closer_mode_requires_kafka_brokers",
			mode:      ModeCloser,
			wantErr:   true,
			errSubstr: "kafka.brokers",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := DefaultConfig()
			cfg.Mode = tc.mode
			cfg.Database.URL = dsn
			cfg.Database.MigrationURL = dsn
			cfg.Redis.Addr = tc.redisAddr
			cfg.Kafka.Brokers = tc.brokers

			err := cfg.ValidateAll()
			if tc.wantErr {
				if err == nil || !strings.Contains(err.Error(), tc.errSubstr) {
					t.Fatalf("ValidateAll() error = %v, want substring %q", err, tc.errSubstr)
				}
				return
			}
			if err != nil {
				t.Fatalf("ValidateAll() unexpected error for mode %q: %v", tc.mode, err)
			}
		})
	}
}

func TestConfig_BareIntegerDurationYAMLExpansion(t *testing.T) {
	t.Setenv(envGracefulTimeout, "30")
	t.Setenv(envCloserInterval, "15")
	t.Setenv(envCloserWatermarkLag, "10")
	t.Setenv(envRedisDialTimeout, "3")
	t.Setenv(envRedisReadTimeout, "4")
	t.Setenv(envRedisWriteTimeout, "5")
	t.Setenv(envRedisEngineTimeout, "2")
	t.Setenv(envKafkaCommitTimeout, "7")
	t.Setenv(envDBMaxConnLifetime, "60")
	t.Setenv(envDBMaxConnIdleTime, "45")
	t.Setenv(envKafkaBroker, "b1.invalid:9092, b2.invalid:9092")

	dsn := synthDSN(schemePostgres, "role-synth", "tok-synth-001", "db.invalid:5432", "db_synth")
	yamlBody := strings.Join([]string{
		"mode: all",
		"server:",
		"  shutdown_timeout: ${LATELEDGER_GRACEFUL_TIMEOUT:5s}",
		"database:",
		"  url: " + dsn,
		"  max_conn_lifetime: ${LATELEDGER_DB_MAX_CONN_LIFETIME:10s}",
		"  max_conn_idle_time: ${LATELEDGER_DB_MAX_CONN_IDLE_TIME:10s}",
		"redis:",
		"  addr: cache.invalid:6379",
		"  dial_timeout: ${LATELEDGER_REDIS_DIAL_TIMEOUT:1s}",
		"  read_timeout: ${LATELEDGER_REDIS_READ_TIMEOUT:1s}",
		"  write_timeout: ${LATELEDGER_REDIS_WRITE_TIMEOUT:1s}",
		"  engine_timeout: ${LATELEDGER_REDIS_ENGINE_TIMEOUT:1s}",
		"closer:",
		"  interval: ${LATELEDGER_CLOSER_INTERVAL:5s}",
		"  watermark_lag: ${LATELEDGER_CLOSER_WATERMARK_LAG:5s}",
		"kafka:",
		"  commit_timeout: ${LATELEDGER_KAFKA_COMMIT_TIMEOUT:2s}",
		"  brokers:",
		`    - "${LATELEDGER_KAFKA_BROKERS:127.0.0.1:9092}"`,
	}, "\n")

	cfgPath := filepath.Join(t.TempDir(), "bare-dur-synth.yaml")
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatalf("write temp config: %v", err)
	}

	cfg, err := LoadFile(cfgPath)
	if err != nil {
		t.Fatalf("LoadFile with bare-integer durations in YAML failed: %v", err)
	}
	if cfg.Server.ShutdownTimeout != 30*time.Second ||
		cfg.Closer.Interval != 15*time.Second ||
		cfg.Closer.WatermarkLag != 10*time.Second ||
		cfg.Redis.DialTimeout != 3*time.Second ||
		cfg.Kafka.CommitTimeout != 7*time.Second ||
		cfg.Database.MaxConnLifetime != 60*time.Second {
		t.Fatalf("unexpected duration expansion: %+v", cfg)
	}
	wantBrokers := []string{"b1.invalid:9092", "b2.invalid:9092"}
	if !slices.Equal(cfg.Kafka.Brokers, wantBrokers) {
		t.Fatalf("Kafka.Brokers = %v, want %v", cfg.Kafka.Brokers, wantBrokers)
	}
}

func TestLoad_TLSFileEnvOverrides(t *testing.T) {
	tmpDir := t.TempDir()
	certPath := filepath.Join(tmpDir, "srv.crt")
	keyPath := filepath.Join(tmpDir, "srv.key")
	caPath := filepath.Join(tmpDir, "ca.crt")
	for _, p := range [...]string{certPath, keyPath, caPath} {
		if err := os.WriteFile(p, []byte("synthetic"), 0o600); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}
	t.Setenv(envTLSCertFile, certPath)
	t.Setenv(envTLSKeyFile, keyPath)
	t.Setenv(envTLSClientCAFile, caPath)
	t.Setenv(envTLSRequireClientCert, "true")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() with TLS env vars failed: %v", err)
	}
	if cfg.Server.TLS.CertFile != certPath || cfg.Server.TLS.KeyFile != keyPath || cfg.Server.TLS.ClientCAFile != caPath || !cfg.Server.TLS.RequireClientCert {
		t.Fatalf("unexpected TLS config: %+v", cfg.Server.TLS)
	}
}

func TestLoad_SecretFileEnvOverrides(t *testing.T) {
	tmpDir := t.TempDir()
	dbURL := synthDSN(schemePostgres, "role-synth", "secret-db-pass", "db.invalid:5432", "db_synth")
	migURL := synthDSN(schemePostgres, "mig-synth", "secret-mig-pass", "db.invalid:5432", "db_synth")
	redisPass := "secret-redis-pass"
	staticTok := "secret-static-tok"
	hmacSec := "secret-hmac-val"

	writeSecret := func(name, content string) string {
		t.Helper()
		p := filepath.Join(tmpDir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatalf("write secret %s: %v", p, err)
		}
		return p
	}

	t.Setenv(envDatabaseURLFile, writeSecret("db_url", dbURL+"\n"))
	t.Setenv(envDatabaseMigrationURLFile, writeSecret("mig_url", migURL+"\r\n"))
	t.Setenv(envRedisPasswordFile, writeSecret("redis_pw", redisPass+"\n"))
	t.Setenv(envAuthStaticTokenFile, writeSecret("static_tok", staticTok+"\n"))
	t.Setenv(envAuthHMACSecretFile, writeSecret("hmac_sec", hmacSec+"\r\n"))

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() with *_FILE env vars failed: %v", err)
	}
	if cfg.Database.URL != dbURL {
		t.Errorf("Database.URL = %q, want %q", cfg.Database.URL, dbURL)
	}
	if cfg.Database.MigrationURL != migURL {
		t.Errorf("Database.MigrationURL = %q, want %q", cfg.Database.MigrationURL, migURL)
	}
	if cfg.Redis.Password != redisPass {
		t.Errorf("Redis.Password = %q, want %q", cfg.Redis.Password, redisPass)
	}
	if cfg.Server.Auth.StaticToken != staticTok {
		t.Errorf("Server.Auth.StaticToken = %q, want %q", cfg.Server.Auth.StaticToken, staticTok)
	}
	if cfg.Server.Auth.HMACSecret != hmacSec {
		t.Errorf("Server.Auth.HMACSecret = %q, want %q", cfg.Server.Auth.HMACSecret, hmacSec)
	}
}

func TestLoad_SecretFileErrors(t *testing.T) {
	t.Setenv(envDatabaseURLFile, filepath.Join(t.TempDir(), "missing-secret"))
	if _, err := Load(); err == nil {
		t.Fatal("Load() expected error for missing *_FILE secret, got nil")
	}
}

func TestLoad_RunSecretsConvention(t *testing.T) {
	secretsDir := t.TempDir()
	prev := defaultSecretsDir
	defaultSecretsDir = secretsDir
	t.Cleanup(func() { defaultSecretsDir = prev })

	dbURL := synthDSN(schemePostgres, "role-synth", "mounted-db-pass", "db.invalid:5432", "db_synth")
	if err := os.WriteFile(filepath.Join(secretsDir, "lateledger_database_url"), []byte(dbURL+"\n"), 0o600); err != nil {
		t.Fatalf("write mounted secret: %v", err)
	}

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() with /run/secrets convention failed: %v", err)
	}
	if cfg.Database.URL != dbURL {
		t.Errorf("Database.URL = %q, want %q", cfg.Database.URL, dbURL)
	}
}
