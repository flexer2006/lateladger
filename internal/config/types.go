package config

import (
	"net/url"
	"time"
)

const (
	ModeAll      = "all"
	ModeIngest   = "ingest"
	ModeConsumer = "consumer"
	ModeCloser   = "closer"
	ModeMigrate  = "migrate"
	ModeReplay   = "replay"
)

const (
	DefaultMode                         = ModeAll
	DefaultHost                         = "0.0.0.0"
	DefaultGRPCPort                     = 8443
	DefaultMetricsPort                  = 9090
	DefaultShutdownTimeout              = 15 * time.Second
	DefaultMaxStreamBatch               = 1000
	MaxPort                             = 65535
	DefaultDBMaxConns             int32 = 25
	DefaultDBMinConns             int32 = 5
	DefaultDBMaxConnLifetime            = 15 * time.Minute
	DefaultDBMaxConnIdleTime            = 5 * time.Minute
	DefaultRedisDB                      = 0
	DefaultRedisDialTimeout             = 5 * time.Second
	DefaultRedisReadTimeout             = 5 * time.Second
	DefaultRedisWriteTimeout            = 5 * time.Second
	DefaultRedisEngineTimeout           = 5 * time.Millisecond
	DefaultRedisPoolSize                = 20
	DefaultKafkaTopic                   = "lateledger.usage.events.v1"
	DefaultKafkaDLQTopic                = "lateledger.usage.events.dlq.v1"
	DefaultKafkaConsumerGroup           = "lateledger-consumer-group-v1"
	DefaultKafkaClientID                = "lateledger-app"
	DefaultKafkaProducerAcks            = "all"
	DefaultKafkaCommitTimeout           = 5 * time.Second
	DefaultKafkaMaxConsumeRetries       = 3
	DefaultKafkaWorkerConcurrency       = 4
	DefaultKafkaChannelBufferSize       = 64
	DefaultCloserInterval               = 60 * time.Second
	DefaultCloserWatermarkLag           = 15 * time.Minute
	DefaultCloserBatchSize              = 500
	DefaultServiceName                  = "lateledger"
	DefaultEnvironment                  = "production"
	DefaultLogLevel                     = "info"
	DefaultPprofHost                    = "127.0.0.1"
	DefaultPprofPort                    = 6060

	invalidURLPlaceholder = "[INVALID_URL]"
	redactedPassword      = "REDACTED"
)

type TLSConfig struct {
	CertFile             string `json:"cert_file" yaml:"cert_file"`
	KeyFile              string `json:"key_file" yaml:"key_file"`
	ClientCAFile         string `json:"client_ca_file" yaml:"client_ca_file"`
	RequireClientCert    bool   `json:"require_client_cert" yaml:"require_client_cert"`
	InsecureDevPlaintext bool   `json:"insecure_dev_plaintext" yaml:"insecure_dev_plaintext"`
}

type AuthConfig struct {
	Mode         string `json:"mode" yaml:"mode"`
	Issuer       string `json:"issuer" yaml:"issuer"`
	Audience     string `json:"audience" yaml:"audience"`
	JWKSURL      string `json:"jwks_url" yaml:"jwks_url"`
	APIKeyHeader string `json:"api_key_header" yaml:"api_key_header"`
	StaticToken  string `json:"-" yaml:"static_token"`
	HMACSecret   string `json:"-" yaml:"hmac_secret"`
	Required     bool   `json:"required" yaml:"required"`
}

type ServerConfig struct {
	Host              string        `json:"host" yaml:"host"`
	TLS               TLSConfig     `json:"tls" yaml:"tls"`
	Auth              AuthConfig    `json:"auth" yaml:"auth"`
	GRPCPort          int           `json:"grpc_port" yaml:"grpc_port"`
	MetricsPort       int           `json:"metrics_port" yaml:"metrics_port"`
	ShutdownTimeout   time.Duration `json:"shutdown_timeout" yaml:"shutdown_timeout"`
	MaxStreamBatch    int           `json:"max_stream_batch" yaml:"max_stream_batch"`
	ReflectionEnabled bool          `json:"reflection_enabled" yaml:"reflection_enabled"`
}

type DatabaseConfig struct {
	URL             string        `json:"-" yaml:"url"`
	MigrationURL    string        `json:"-" yaml:"migration_url"`
	MaxConnLifetime time.Duration `json:"max_conn_lifetime" yaml:"max_conn_lifetime"`
	MaxConnIdleTime time.Duration `json:"max_conn_idle_time" yaml:"max_conn_idle_time"`
	MaxConns        int32         `json:"max_conns" yaml:"max_conns"`
	MinConns        int32         `json:"min_conns" yaml:"min_conns"`
}

type RedisConfig struct {
	Addr          string        `json:"addr" yaml:"addr"`
	Password      string        `json:"-" yaml:"password"`
	DB            int           `json:"db" yaml:"db"`
	DialTimeout   time.Duration `json:"dial_timeout" yaml:"dial_timeout"`
	ReadTimeout   time.Duration `json:"read_timeout" yaml:"read_timeout"`
	WriteTimeout  time.Duration `json:"write_timeout" yaml:"write_timeout"`
	EngineTimeout time.Duration `json:"engine_timeout" yaml:"engine_timeout"`
	PoolSize      int           `json:"pool_size" yaml:"pool_size"`
}

type KafkaConfig struct {
	Topic             string        `json:"topic" yaml:"topic"`
	DLQTopic          string        `json:"dlq_topic" yaml:"dlq_topic"`
	ConsumerGroup     string        `json:"consumer_group" yaml:"consumer_group"`
	ClientID          string        `json:"client_id" yaml:"client_id"`
	ProducerAcks      string        `json:"producer_acks" yaml:"producer_acks"`
	Brokers           []string      `json:"brokers" yaml:"brokers"`
	CommitTimeout     time.Duration `json:"commit_timeout" yaml:"commit_timeout"`
	MaxConsumeRetries int           `json:"max_consume_retries" yaml:"max_consume_retries"`
	WorkerConcurrency int           `json:"worker_concurrency" yaml:"worker_concurrency"`
	ChannelBufferSize int           `json:"channel_buffer_size" yaml:"channel_buffer_size"`
}

type CloserConfig struct {
	Interval     time.Duration `json:"interval" yaml:"interval"`
	WatermarkLag time.Duration `json:"watermark_lag" yaml:"watermark_lag"`
	BatchSize    int           `json:"batch_size" yaml:"batch_size"`
}

type TelemetryConfig struct {
	ServiceName  string `json:"service_name" yaml:"service_name"`
	Environment  string `json:"environment" yaml:"environment"`
	LogLevel     string `json:"log_level" yaml:"log_level"`
	OTLPEndpoint string `json:"otlp_endpoint" yaml:"otlp_endpoint"`
	PprofAddr    string `json:"pprof_addr" yaml:"pprof_addr"`
	PprofEnabled bool   `json:"pprof_enabled" yaml:"pprof_enabled"`
}

type Config struct {
	Kafka     KafkaConfig     `json:"kafka" yaml:"kafka"`
	Telemetry TelemetryConfig `json:"telemetry" yaml:"telemetry"`
	Database  DatabaseConfig  `json:"database" yaml:"database"`
	Mode      string          `json:"mode" yaml:"mode"`
	Redis     RedisConfig     `json:"redis" yaml:"redis"`
	Server    ServerConfig    `json:"server" yaml:"server"`
	Closer    CloserConfig    `json:"closer" yaml:"closer"`
}

func sanitizedURL(rawURL string) string {
	if rawURL == "" {
		return ""
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return invalidURLPlaceholder
	}
	if u.User != nil {
		if _, hasPass := u.User.Password(); hasPass {
			u.User = url.UserPassword(u.User.Username(), redactedPassword)
		}
	}
	return u.String()
}

func (c *Config) SanitizedDatabaseURL() string {
	return sanitizedURL(c.Database.URL)
}

func (c *Config) SanitizedMigrationURL() string {
	return sanitizedURL(c.Database.MigrationURL)
}
