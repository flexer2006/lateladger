package config

import (
	"cmp"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"go.uber.org/config"
)

const (
	envConfig                  = "LATELEDGER_CONFIG"
	envMode                    = "LATELEDGER_MODE"
	envGRPCHost                = "LATELEDGER_GRPC_HOST"
	envGRPCPort                = "LATELEDGER_GRPC_PORT"
	envLegacyGRPCPort          = "GRPC_PORT"
	envLegacyPort              = "PORT"
	envMetricsPort             = "LATELEDGER_METRICS_PORT"
	envGracefulTimeout         = "LATELEDGER_GRACEFUL_TIMEOUT"
	envGracefulTimeoutSec      = "LATELEDGER_GRACEFUL_TIMEOUT_SEC"
	envMaxStreamBatch          = "LATELEDGER_MAX_STREAM_BATCH"
	envGRPCReflectionEnabled   = "LATELEDGER_GRPC_REFLECTION_ENABLED"
	envTLSCertFile             = "LATELEDGER_TLS_CERT_FILE"
	envTLSKeyFile              = "LATELEDGER_TLS_KEY_FILE"
	envTLSClientCAFile         = "LATELEDGER_TLS_CLIENT_CA_FILE"
	envTLSRequireClientCert    = "LATELEDGER_TLS_REQUIRE_CLIENT_CERT"
	envTLSInsecureDevPlaintext = "LATELEDGER_TLS_INSECURE_DEV_PLAINTEXT"
	envAuthMode                = "LATELEDGER_AUTH_MODE"
	envAuthIssuer              = "LATELEDGER_AUTH_ISSUER"
	envAuthAudience            = "LATELEDGER_AUTH_AUDIENCE"
	envAuthJWKSURL             = "LATELEDGER_AUTH_JWKS_URL"
	//nolint:gosec // Environment variable name constant, not a hardcoded credential.
	envAuthAPIKeyHeader = "LATELEDGER_AUTH_API_KEY_HEADER"
	//nolint:gosec // Environment variable name constant, not a hardcoded credential.
	envAuthStaticToken = "LATELEDGER_AUTH_STATIC_TOKEN"
	//nolint:gosec // Environment variable name constant, not a hardcoded credential.
	envAuthStaticTokenFile = "LATELEDGER_AUTH_STATIC_TOKEN_FILE"
	//nolint:gosec // Environment variable name constant, not a hardcoded credential.
	envAuthHMACSecret = "LATELEDGER_AUTH_HMAC_SECRET"
	//nolint:gosec // Environment variable name constant, not a hardcoded credential.
	envAuthHMACSecretFile       = "LATELEDGER_AUTH_HMAC_SECRET_FILE"
	envAuthRequired             = "LATELEDGER_AUTH_REQUIRED"
	envDatabaseURL              = "LATELEDGER_DATABASE_URL"
	envDatabaseURLFile          = "LATELEDGER_DATABASE_URL_FILE"
	envLegacyDatabaseURL        = "DATABASE_URL"
	envLegacyPostgresURL        = "POSTGRES_URL"
	envDatabaseMigrationURL     = "LATELEDGER_DATABASE_MIGRATION_URL"
	envDatabaseMigrationURLFile = "LATELEDGER_DATABASE_MIGRATION_URL_FILE"
	envDBMaxConns               = "LATELEDGER_DB_MAX_CONNS"
	envLegacyDBMaxConns         = "DB_MAX_CONNS"
	envDBMinConns               = "LATELEDGER_DB_MIN_CONNS"
	envLegacyMinConns           = "LATELEDGER_MIN_CONNS"
	envLegacyShortMinConns      = "MIN_CONNS"
	envLegacyDBMinConns         = "DB_MIN_CONNS"
	envDBMaxConnLifetime        = "LATELEDGER_DB_MAX_CONN_LIFETIME"
	envLegacyMaxLifetime        = "LATELEDGER_MAX_LIFETIME"
	envLegacyShortMaxLifetime   = "MAX_LIFETIME"
	envLegacyDBMaxConnLifetime  = "DB_MAX_CONN_LIFETIME"
	envDBMaxConnIdleTime        = "LATELEDGER_DB_MAX_CONN_IDLE_TIME"
	envLegacyMaxIdleTime        = "LATELEDGER_MAX_IDLE_TIME"
	envLegacyShortMaxIdleTime   = "MAX_IDLE_TIME"
	envLegacyDBMaxConnIdleTime  = "DB_MAX_CONN_IDLE_TIME"
	envRedisAddr                = "LATELEDGER_REDIS_ADDR"
	envLegacyRedisAddr          = "REDIS_ADDR"
	envLegacyRedisURL           = "REDIS_URL"
	envRedisPassword            = "LATELEDGER_REDIS_PASSWORD"
	envRedisPasswordFile        = "LATELEDGER_REDIS_PASSWORD_FILE"
	envRedisDB                  = "LATELEDGER_REDIS_DB"
	envLegacyRedisDB            = "REDIS_DB"
	envRedisDialTimeout         = "LATELEDGER_REDIS_DIAL_TIMEOUT"
	envLegacyDialTimeout        = "LATELEDGER_DIAL_TIMEOUT"
	envLegacyShortDialTimeout   = "DIAL_TIMEOUT"
	envRedisReadTimeout         = "LATELEDGER_REDIS_READ_TIMEOUT"
	envLegacyReadTimeout        = "LATELEDGER_READ_TIMEOUT"
	envLegacyShortReadTimeout   = "READ_TIMEOUT"
	envRedisWriteTimeout        = "LATELEDGER_REDIS_WRITE_TIMEOUT"
	envLegacyWriteTimeout       = "LATELEDGER_WRITE_TIMEOUT"
	envLegacyShortWriteTimeout  = "WRITE_TIMEOUT"
	envRedisEngineTimeout       = "LATELEDGER_REDIS_ENGINE_TIMEOUT"
	envRedisPoolSize            = "LATELEDGER_REDIS_POOL_SIZE"
	envLegacyPoolSize           = "LATELEDGER_POOL_SIZE"
	envLegacyShortPoolSize      = "POOL_SIZE"
	envLegacyRedisPoolSize      = "REDIS_POOL_SIZE"
	envCloserInterval           = "LATELEDGER_CLOSER_INTERVAL"
	envCloserIntervalSec        = "LATELEDGER_CLOSER_INTERVAL_SEC"
	envCloserWatermarkLag       = "LATELEDGER_CLOSER_WATERMARK_LAG"
	envCloserGracePeriodSec     = "LATELEDGER_CLOSER_GRACE_PERIOD_SEC"
	envCloserBatchSize          = "LATELEDGER_CLOSER_BATCH_SIZE"
	envKafkaTopic               = "LATELEDGER_KAFKA_TOPIC"
	envKafkaDLQTopic            = "LATELEDGER_KAFKA_DLQ_TOPIC"
	envKafkaGroup               = "LATELEDGER_KAFKA_GROUP"
	envKafkaClientID            = "LATELEDGER_KAFKA_CLIENT_ID"
	envKafkaProducerAcks        = "LATELEDGER_KAFKA_PRODUCER_ACKS"
	envKafkaCommitTimeout       = "LATELEDGER_KAFKA_COMMIT_TIMEOUT"
	envKafkaMaxConsumeRetries   = "LATELEDGER_KAFKA_MAX_CONSUME_RETRIES"
	envKafkaWorkerConcurrency   = "LATELEDGER_KAFKA_WORKER_CONCURRENCY"
	envKafkaChannelBufferSize   = "LATELEDGER_KAFKA_CHANNEL_BUFFER_SIZE"
	envKafkaBrokers             = "LATELEDGER_KAFKA_BROKERS"
	envKafkaBroker              = "LATELEDGER_KAFKA_BROKER"
	envLegacyKafkaBrokers       = "KAFKA_BROKERS"
	envTelemetryServiceName     = "LATELEDGER_TELEMETRY_SERVICE_NAME"
	envTelemetryEnvironment     = "LATELEDGER_TELEMETRY_ENVIRONMENT"
	envLogLevel                 = "LATELEDGER_LOG_LEVEL"
	envLegacyLogLevel           = "LOG_LEVEL"
	envOTLPEndpoint             = "LATELEDGER_OTLP_ENDPOINT"
	envPprofEnabled             = "LATELEDGER_PPROF_ENABLED"
	envPprofAddr                = "LATELEDGER_PPROF_ADDR"

	defaultYAMLOptionExtraCap = 2
	decimalBase               = 10
	int32BitSize              = 32
	brokerSeparator           = ","
	secondsSuffix             = "s"
)

var defaultSecretsDir = "/run/secrets"

var defaultConfigCandidates = [...]string{
	"deploy/lateledger.yaml",
	"lateledger.yaml",
}

func defaultPprofAddr() string {
	return net.JoinHostPort(DefaultPprofHost, strconv.Itoa(DefaultPprofPort))
}

func DefaultConfig() *Config {
	return new(Config{
		Mode: DefaultMode,
		Server: ServerConfig{
			Host:            DefaultHost,
			GRPCPort:        DefaultGRPCPort,
			MetricsPort:     DefaultMetricsPort,
			ShutdownTimeout: DefaultShutdownTimeout,
			MaxStreamBatch:  DefaultMaxStreamBatch,
		},
		Database: DatabaseConfig{
			MaxConns:        DefaultDBMaxConns,
			MinConns:        DefaultDBMinConns,
			MaxConnLifetime: DefaultDBMaxConnLifetime,
			MaxConnIdleTime: DefaultDBMaxConnIdleTime,
		},
		Redis: RedisConfig{
			DB:            DefaultRedisDB,
			DialTimeout:   DefaultRedisDialTimeout,
			ReadTimeout:   DefaultRedisReadTimeout,
			WriteTimeout:  DefaultRedisWriteTimeout,
			EngineTimeout: DefaultRedisEngineTimeout,
			PoolSize:      DefaultRedisPoolSize,
		},
		Kafka: KafkaConfig{
			Topic:             DefaultKafkaTopic,
			DLQTopic:          DefaultKafkaDLQTopic,
			ConsumerGroup:     DefaultKafkaConsumerGroup,
			ClientID:          DefaultKafkaClientID,
			ProducerAcks:      DefaultKafkaProducerAcks,
			CommitTimeout:     DefaultKafkaCommitTimeout,
			MaxConsumeRetries: DefaultKafkaMaxConsumeRetries,
			WorkerConcurrency: DefaultKafkaWorkerConcurrency,
			ChannelBufferSize: DefaultKafkaChannelBufferSize,
		},
		Closer: CloserConfig{
			Interval:     DefaultCloserInterval,
			WatermarkLag: DefaultCloserWatermarkLag,
			BatchSize:    DefaultCloserBatchSize,
		},
		Telemetry: TelemetryConfig{
			ServiceName:  DefaultServiceName,
			Environment:  DefaultEnvironment,
			LogLevel:     DefaultLogLevel,
			PprofAddr:    defaultPprofAddr(),
			PprofEnabled: false,
		},
	})
}

func defaultIfNonPositive[T cmp.Ordered](v, fallback T) T {
	var zero T
	if v <= zero {
		return fallback
	}
	return v
}

func defaultIfBlank(v, fallback string) string {
	return cmp.Or(strings.TrimSpace(v), fallback)
}

func (c ServerConfig) WithDefaults() ServerConfig {
	c.Host = defaultIfBlank(c.Host, DefaultHost)
	c.ShutdownTimeout = defaultIfNonPositive(c.ShutdownTimeout, DefaultShutdownTimeout)
	c.MaxStreamBatch = defaultIfNonPositive(c.MaxStreamBatch, DefaultMaxStreamBatch)
	return c
}

func (c DatabaseConfig) WithDefaults() DatabaseConfig {
	c.MaxConns = defaultIfNonPositive(c.MaxConns, DefaultDBMaxConns)
	c.MaxConnLifetime = defaultIfNonPositive(c.MaxConnLifetime, DefaultDBMaxConnLifetime)
	c.MaxConnIdleTime = defaultIfNonPositive(c.MaxConnIdleTime, DefaultDBMaxConnIdleTime)
	return c
}

func (c RedisConfig) WithDefaults() RedisConfig {
	c.DialTimeout = defaultIfNonPositive(c.DialTimeout, DefaultRedisDialTimeout)
	c.ReadTimeout = defaultIfNonPositive(c.ReadTimeout, DefaultRedisReadTimeout)
	c.WriteTimeout = defaultIfNonPositive(c.WriteTimeout, DefaultRedisWriteTimeout)
	c.EngineTimeout = defaultIfNonPositive(c.EngineTimeout, DefaultRedisEngineTimeout)
	c.PoolSize = defaultIfNonPositive(c.PoolSize, DefaultRedisPoolSize)
	return c
}

func (c KafkaConfig) WithDefaults() KafkaConfig {
	c.Topic = defaultIfBlank(c.Topic, DefaultKafkaTopic)
	c.DLQTopic = defaultIfBlank(c.DLQTopic, DefaultKafkaDLQTopic)
	c.ConsumerGroup = defaultIfBlank(c.ConsumerGroup, DefaultKafkaConsumerGroup)
	c.ClientID = defaultIfBlank(c.ClientID, DefaultKafkaClientID)
	c.ProducerAcks = defaultIfBlank(c.ProducerAcks, DefaultKafkaProducerAcks)
	c.CommitTimeout = defaultIfNonPositive(c.CommitTimeout, DefaultKafkaCommitTimeout)
	if c.MaxConsumeRetries < 0 {
		c.MaxConsumeRetries = DefaultKafkaMaxConsumeRetries
	}
	c.WorkerConcurrency = defaultIfNonPositive(c.WorkerConcurrency, DefaultKafkaWorkerConcurrency)
	c.ChannelBufferSize = defaultIfNonPositive(c.ChannelBufferSize, DefaultKafkaChannelBufferSize)
	return c
}

func (c CloserConfig) WithDefaults() CloserConfig {
	c.Interval = defaultIfNonPositive(c.Interval, DefaultCloserInterval)
	c.BatchSize = defaultIfNonPositive(c.BatchSize, DefaultCloserBatchSize)
	return c
}

func (c TelemetryConfig) WithDefaults() TelemetryConfig {
	c.ServiceName = defaultIfBlank(c.ServiceName, DefaultServiceName)
	c.Environment = defaultIfBlank(c.Environment, DefaultEnvironment)
	c.LogLevel = defaultIfBlank(c.LogLevel, DefaultLogLevel)
	c.PprofAddr = defaultIfBlank(c.PprofAddr, defaultPprofAddr())
	return c
}

func (c *Config) WithDefaults() *Config {
	if c == nil {
		return DefaultConfig()
	}
	cp := *c
	cp.Mode = defaultIfBlank(cp.Mode, DefaultMode)
	cp.Server = cp.Server.WithDefaults()
	cp.Database = cp.Database.WithDefaults()
	cp.Redis = cp.Redis.WithDefaults()
	cp.Kafka = cp.Kafka.WithDefaults()
	cp.Closer = cp.Closer.WithDefaults()
	cp.Telemetry = cp.Telemetry.WithDefaults()
	return new(cp)
}

func Load(customOpts ...config.YAMLOption) (*Config, error) {
	filePath, err := discoverConfigFile()
	if err != nil {
		return nil, err
	}
	return loadWithOptions(filePath, customOpts...)
}

func LoadFile(path string, customOpts ...config.YAMLOption) (*Config, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("config file path must not be empty")
	}
	return loadWithOptions(path, customOpts...)
}

func discoverConfigFile() (string, error) {
	if envFile, ok := os.LookupEnv(envConfig); ok && strings.TrimSpace(envFile) != "" {
		clean, err := statRegularFile(envFile)
		if err != nil {
			return "", fmt.Errorf("config file %q: %w", envFile, err)
		}
		return clean, nil
	}
	for _, candidate := range defaultConfigCandidates {
		if _, err := statRegularFile(candidate); err == nil {
			return candidate, nil
		}
	}
	return "", nil
}

func openYAMLOption(path string) (config.YAMLOption, func() error, error) {
	clean := filepath.Clean(path)
	dir := filepath.Dir(clean)
	base := filepath.Base(clean)
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, nil, fmt.Errorf("config file %q: %w", path, err)
	}
	fi, err := root.Stat(base)
	if err != nil {
		_ = root.Close()
		return nil, nil, fmt.Errorf("config file %q: %w", path, err)
	}
	if fi.IsDir() {
		_ = root.Close()
		return nil, nil, fmt.Errorf("config file %q is a directory", path)
	}
	f, err := root.Open(base)
	if err != nil {
		_ = root.Close()
		return nil, nil, fmt.Errorf("config file %q: %w", path, err)
	}
	closeFn := func() error {
		return errors.Join(f.Close(), root.Close())
	}
	return config.Source(f), closeFn, nil
}

func loadWithOptions(filePath string, customOpts ...config.YAMLOption) (*Config, error) {
	cfg := DefaultConfig()

	if filePath != "" || len(customOpts) > 0 {
		opts := make([]config.YAMLOption, 0, len(customOpts)+defaultYAMLOptionExtraCap)
		if filePath != "" {
			fileOpt, closeFn, err := openYAMLOption(filePath)
			if err != nil {
				return nil, err
			}
			defer func() {
				_ = closeFn()
			}()
			opts = append(opts, fileOpt)
		}
		opts = append(opts, customOpts...)
		opts = append(opts, config.Expand(customLookupEnv))

		provider, err := config.NewYAML(opts...)
		if err != nil {
			return nil, fmt.Errorf("failed to initialize config provider: %w", err)
		}
		if popErr := provider.Get(config.Root).Populate(cfg); popErr != nil {
			return nil, fmt.Errorf("failed to populate config struct: %w", popErr)
		}
		cfg = cfg.WithDefaults()
	}

	if err := applyEnvOverrides(cfg); err != nil {
		return nil, err
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("configuration validation failed: %w", err)
	}

	return cfg, nil
}

func splitBrokers(raw string) []string {
	var cleaned []string
	for part := range strings.SplitSeq(raw, brokerSeparator) {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			cleaned = append(cleaned, trimmed)
		}
	}
	return cleaned
}

func sanitizeBrokersString(s string) string {
	return strings.Join(splitBrokers(s), brokerSeparator)
}

func lookupFirstEnv(keys ...string) (string, string, bool) {
	for _, k := range keys {
		if val, ok := os.LookupEnv(k); ok && val != "" {
			return val, k, true
		}
	}
	return "", "", false
}

var envAliases = map[string][]string{
	envDatabaseURL:        {envLegacyDatabaseURL, envLegacyPostgresURL},
	envGRPCPort:           {envLegacyGRPCPort, envLegacyPort},
	envRedisAddr:          {envLegacyRedisAddr, envLegacyRedisURL},
	envKafkaBrokers:       {envKafkaBroker, envLegacyKafkaBrokers},
	envKafkaBroker:        {envKafkaBrokers, envLegacyKafkaBrokers},
	envLogLevel:           {envLegacyLogLevel},
	envGracefulTimeout:    {envGracefulTimeoutSec},
	envCloserInterval:     {envCloserIntervalSec},
	envCloserWatermarkLag: {envCloserGracePeriodSec},
	envDBMaxConns:         {envLegacyDBMaxConns},
	envDBMinConns:         {envLegacyMinConns, envLegacyShortMinConns, envLegacyDBMinConns},
	envDBMaxConnLifetime:  {envLegacyMaxLifetime, envLegacyShortMaxLifetime, envLegacyDBMaxConnLifetime},
	envDBMaxConnIdleTime:  {envLegacyMaxIdleTime, envLegacyShortMaxIdleTime, envLegacyDBMaxConnIdleTime},
	envRedisDB:            {envLegacyRedisDB},
	envRedisPoolSize:      {envLegacyPoolSize, envLegacyShortPoolSize, envLegacyRedisPoolSize},
	envRedisDialTimeout:   {envLegacyDialTimeout, envLegacyShortDialTimeout},
	envRedisReadTimeout:   {envLegacyReadTimeout, envLegacyShortReadTimeout},
	envRedisWriteTimeout:  {envLegacyWriteTimeout, envLegacyShortWriteTimeout},
}

var durationEnvKeys = map[string]struct{}{
	envGracefulTimeout:         {},
	envGracefulTimeoutSec:      {},
	envDBMaxConnLifetime:       {},
	envLegacyMaxLifetime:       {},
	envLegacyShortMaxLifetime:  {},
	envLegacyDBMaxConnLifetime: {},
	envDBMaxConnIdleTime:       {},
	envLegacyMaxIdleTime:       {},
	envLegacyShortMaxIdleTime:  {},
	envLegacyDBMaxConnIdleTime: {},
	envRedisDialTimeout:        {},
	envLegacyDialTimeout:       {},
	envLegacyShortDialTimeout:  {},
	envRedisReadTimeout:        {},
	envLegacyReadTimeout:       {},
	envLegacyShortReadTimeout:  {},
	envRedisWriteTimeout:       {},
	envLegacyWriteTimeout:      {},
	envLegacyShortWriteTimeout: {},
	envRedisEngineTimeout:      {},
	envCloserInterval:          {},
	envCloserIntervalSec:       {},
	envCloserWatermarkLag:      {},
	envCloserGracePeriodSec:    {},
	envKafkaCommitTimeout:      {},
}

var brokerEnvKeys = map[string]struct{}{
	envKafkaBroker:        {},
	envKafkaBrokers:       {},
	envLegacyKafkaBrokers: {},
}

func lookupCanonicalEnv(key string) (string, string, bool) {
	if val, ok := os.LookupEnv(key); ok && val != "" {
		return val, key, true
	}
	if aliases, ok := envAliases[key]; ok {
		return lookupFirstEnv(aliases...)
	}
	return "", "", false
}

func normalizeEnvValue(key, val string) string {
	if _, isBroker := brokerEnvKeys[key]; isBroker {
		return sanitizeBrokersString(val)
	}
	if _, isDuration := durationEnvKeys[key]; isDuration {
		trimmed := strings.TrimSpace(val)
		if trimmed != "" {
			if _, err := strconv.Atoi(trimmed); err == nil {
				return trimmed + secondsSuffix
			}
		}
	}
	return val
}

func customLookupEnv(key string) (string, bool) {
	if val, foundKey, ok := lookupCanonicalEnv(key); ok {
		return normalizeEnvValue(foundKey, val), true
	}
	return os.LookupEnv(key)
}

func normalizeBrokers(raw string) []string {
	if cleaned := splitBrokers(raw); len(cleaned) > 0 {
		return cleaned
	}
	return []string{}
}

type envApplier struct {
	err error
}

func (a *envApplier) str(key string, dst *string) {
	if a.err != nil {
		return
	}
	if val, _, ok := lookupCanonicalEnv(key); ok {
		*dst = val
	}
}

type strEnvBinding struct {
	dst *string
	key string
}

func readSecretFile(path string) (string, error) {
	clean := filepath.Clean(path)
	dir := filepath.Dir(clean)
	base := filepath.Base(clean)
	root, err := os.OpenRoot(dir)
	if err != nil {
		return "", fmt.Errorf("secret file %q: %w", path, err)
	}
	defer func() {
		_ = root.Close()
	}()
	fi, err := root.Stat(base)
	if err != nil {
		return "", fmt.Errorf("secret file %q: %w", path, err)
	}
	if fi.IsDir() {
		return "", fmt.Errorf("secret file %q is a directory", path)
	}
	data, err := root.ReadFile(base)
	if err != nil {
		return "", fmt.Errorf("secret file %q: %w", path, err)
	}
	return strings.TrimRight(string(data), "\r\n"), nil
}

func (a *envApplier) applySecret(envKey, fileEnvKey string, dst *string, allowEmpty bool) {
	if a.err != nil {
		return
	}
	if filePath, ok := os.LookupEnv(fileEnvKey); ok && strings.TrimSpace(filePath) != "" {
		val, err := readSecretFile(filePath)
		if err != nil {
			a.err = fmt.Errorf("config env %s: %w", fileEnvKey, err)
			return
		}
		*dst = val
		return
	}
	if allowEmpty {
		if val, ok := os.LookupEnv(envKey); ok {
			*dst = val
			return
		}
	} else if val, _, ok := lookupCanonicalEnv(envKey); ok {
		*dst = val
		return
	}
	if defaultSecretsDir != "" {
		candidate := filepath.Join(defaultSecretsDir, strings.ToLower(envKey))
		if _, err := statRegularFile(candidate); err == nil {
			val, readErr := readSecretFile(candidate)
			if readErr != nil {
				a.err = readErr
				return
			}
			*dst = val
		}
	}
}

func (a *envApplier) secret(envKey, fileEnvKey string, dst *string) {
	a.applySecret(envKey, fileEnvKey, dst, false)
}

func (a *envApplier) secretAllowEmpty(envKey, fileEnvKey string, dst *string) {
	a.applySecret(envKey, fileEnvKey, dst, true)
}

func (a *envApplier) strAllowEmpty(key string, dst *string) {
	if a.err != nil {
		return
	}
	if val, ok := os.LookupEnv(key); ok {
		*dst = val
	}
}

func applyParsedEnv[T any](a *envApplier, key string, dst *T, parse func(string) (T, error)) {
	if a.err != nil {
		return
	}
	val, foundKey, ok := lookupCanonicalEnv(key)
	if !ok {
		return
	}
	parsed, err := parse(val)
	if err != nil {
		a.err = fmt.Errorf("config env %s=%q: %w", foundKey, val, err)
		return
	}
	*dst = parsed
}

func (a *envApplier) int(key string, dst *int) {
	applyParsedEnv(a, key, dst, strconv.Atoi)
}

func (a *envApplier) int32(key string, dst *int32) {
	applyParsedEnv(a, key, dst, parseInt32Env)
}

func (a *envApplier) bool(key string, dst *bool) {
	applyParsedEnv(a, key, dst, strconv.ParseBool)
}

func (a *envApplier) duration(key string, dst *time.Duration) {
	applyParsedEnv(a, key, dst, parseDurationEnv)
}

func parseInt32Env(val string) (int32, error) {
	parsed, err := strconv.ParseInt(val, decimalBase, int32BitSize)
	if err != nil {
		return 0, err
	}
	return int32(parsed), nil
}

func parseDurationEnv(val string) (time.Duration, error) {
	if d, err := time.ParseDuration(val); err == nil {
		return d, nil
	}
	if sec, err := strconv.Atoi(val); err == nil {
		return time.Duration(sec) * time.Second, nil
	}
	return 0, errors.New("invalid duration")
}

func applyAuthEnv(a *envApplier, cfg *AuthConfig) {
	for _, b := range [...]strEnvBinding{
		{&cfg.Mode, envAuthMode},
		{&cfg.Issuer, envAuthIssuer},
		{&cfg.Audience, envAuthAudience},
		{&cfg.JWKSURL, envAuthJWKSURL},
		{&cfg.APIKeyHeader, envAuthAPIKeyHeader},
	} {
		a.str(b.key, b.dst)
	}
	a.secretAllowEmpty(envAuthStaticToken, envAuthStaticTokenFile, &cfg.StaticToken)
	a.secretAllowEmpty(envAuthHMACSecret, envAuthHMACSecretFile, &cfg.HMACSecret)
	a.bool(envAuthRequired, &cfg.Required)
}

func applyServerEnv(a *envApplier, cfg *ServerConfig) {
	a.str(envGRPCHost, &cfg.Host)
	a.int(envGRPCPort, &cfg.GRPCPort)
	a.int(envMetricsPort, &cfg.MetricsPort)
	a.duration(envGracefulTimeout, &cfg.ShutdownTimeout)
	a.int(envMaxStreamBatch, &cfg.MaxStreamBatch)
	a.bool(envGRPCReflectionEnabled, &cfg.ReflectionEnabled)
	a.str(envTLSCertFile, &cfg.TLS.CertFile)
	a.str(envTLSKeyFile, &cfg.TLS.KeyFile)
	a.str(envTLSClientCAFile, &cfg.TLS.ClientCAFile)
	a.bool(envTLSRequireClientCert, &cfg.TLS.RequireClientCert)
	a.bool(envTLSInsecureDevPlaintext, &cfg.TLS.InsecureDevPlaintext)
	applyAuthEnv(a, &cfg.Auth)
}

func applyDatabaseEnv(a *envApplier, cfg *DatabaseConfig) {
	a.secret(envDatabaseURL, envDatabaseURLFile, &cfg.URL)
	a.secret(envDatabaseMigrationURL, envDatabaseMigrationURLFile, &cfg.MigrationURL)
	a.int32(envDBMaxConns, &cfg.MaxConns)
	a.int32(envDBMinConns, &cfg.MinConns)
	a.duration(envDBMaxConnLifetime, &cfg.MaxConnLifetime)
	a.duration(envDBMaxConnIdleTime, &cfg.MaxConnIdleTime)
}

func applyRedisEnv(a *envApplier, cfg *RedisConfig) {
	a.str(envRedisAddr, &cfg.Addr)
	a.secretAllowEmpty(envRedisPassword, envRedisPasswordFile, &cfg.Password)
	a.int(envRedisDB, &cfg.DB)
	a.duration(envRedisDialTimeout, &cfg.DialTimeout)
	a.duration(envRedisReadTimeout, &cfg.ReadTimeout)
	a.duration(envRedisWriteTimeout, &cfg.WriteTimeout)
	a.duration(envRedisEngineTimeout, &cfg.EngineTimeout)
	a.int(envRedisPoolSize, &cfg.PoolSize)
}

func applyCloserEnv(a *envApplier, cfg *CloserConfig) {
	a.duration(envCloserInterval, &cfg.Interval)
	a.duration(envCloserWatermarkLag, &cfg.WatermarkLag)
	a.int(envCloserBatchSize, &cfg.BatchSize)
}

func applyKafkaEnv(a *envApplier, cfg *KafkaConfig) {
	a.str(envKafkaTopic, &cfg.Topic)
	a.str(envKafkaDLQTopic, &cfg.DLQTopic)
	a.str(envKafkaGroup, &cfg.ConsumerGroup)
	a.str(envKafkaClientID, &cfg.ClientID)
	a.str(envKafkaProducerAcks, &cfg.ProducerAcks)
	a.duration(envKafkaCommitTimeout, &cfg.CommitTimeout)
	a.int(envKafkaMaxConsumeRetries, &cfg.MaxConsumeRetries)
	a.int(envKafkaWorkerConcurrency, &cfg.WorkerConcurrency)
	a.int(envKafkaChannelBufferSize, &cfg.ChannelBufferSize)
	if rawBrokers, _, ok := lookupCanonicalEnv(envKafkaBrokers); ok {
		cfg.Brokers = normalizeBrokers(rawBrokers)
	} else if len(cfg.Brokers) == 1 && strings.Contains(cfg.Brokers[0], brokerSeparator) {
		cfg.Brokers = normalizeBrokers(cfg.Brokers[0])
	}
}

func applyTelemetryEnv(a *envApplier, cfg *TelemetryConfig) {
	a.str(envTelemetryServiceName, &cfg.ServiceName)
	a.str(envTelemetryEnvironment, &cfg.Environment)
	a.str(envLogLevel, &cfg.LogLevel)
	a.strAllowEmpty(envOTLPEndpoint, &cfg.OTLPEndpoint)
	a.bool(envPprofEnabled, &cfg.PprofEnabled)
	a.str(envPprofAddr, &cfg.PprofAddr)
}

func applyEnvOverrides(cfg *Config) error {
	var a envApplier
	a.str(envMode, &cfg.Mode)
	applyServerEnv(&a, &cfg.Server)
	applyDatabaseEnv(&a, &cfg.Database)
	applyRedisEnv(&a, &cfg.Redis)
	applyCloserEnv(&a, &cfg.Closer)
	applyKafkaEnv(&a, &cfg.Kafka)
	applyTelemetryEnv(&a, &cfg.Telemetry)
	return a.err
}
