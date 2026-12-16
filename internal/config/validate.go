package config

import (
	"cmp"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	logLevelDebug  = "debug"
	logLevelInfo   = "info"
	logLevelWarn   = "warn"
	logLevelError  = "error"
	logLevelDPanic = "dpanic"
	logLevelPanic  = "panic"
	logLevelFatal  = "fatal"

	schemePostgres   = "postgres"
	schemePostgresql = "postgresql"

	kafkaAcksAll        = "all"
	kafkaAcksAllNumeric = "-1"

	fieldDatabaseURL          = "database.url"
	fieldDatabaseMigrationURL = "database.migration_url"

	infraValidationCap = 3
)

func isValidMode(mode string) bool {
	switch mode {
	case ModeAll, ModeIngest, ModeConsumer, ModeCloser, ModeMigrate, ModeReplay:
		return true
	default:
		return false
	}
}

func isLoopbackHost(host string) bool {
	trimmed := strings.Trim(strings.TrimSpace(host), "[]")
	if strings.EqualFold(trimmed, "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(trimmed)
	return err == nil && addr.IsLoopback()
}

func statRegularFile(path string) (string, error) {
	clean := filepath.Clean(path)
	root, err := os.OpenRoot(filepath.Dir(clean))
	if err != nil {
		return "", err
	}
	fi, statErr := root.Stat(filepath.Base(clean))
	closeErr := root.Close()
	if statErr != nil {
		return "", statErr
	}
	if closeErr != nil {
		return "", fmt.Errorf("close root: %w", closeErr)
	}
	if fi.IsDir() {
		return "", fmt.Errorf("%q is a directory", path)
	}
	return clean, nil
}

func validateReadableFile(field, path string, errs *[]error) {
	if _, err := statRegularFile(path); err != nil {
		*errs = append(*errs, fmt.Errorf("%s: %w", field, err))
	}
}

func isValidLogLevel(level string) bool {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case logLevelDebug, logLevelInfo, logLevelWarn, logLevelError, logLevelDPanic, logLevelPanic, logLevelFatal:
		return true
	default:
		return false
	}
}

func validatePostgresURL(field, rawURL string) error {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return fmt.Errorf("%s: must not be empty", field)
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		if urlErr, ok := errors.AsType[*url.Error](err); ok && urlErr != nil {
			return fmt.Errorf("%s: invalid URL: %w", field, urlErr.Err)
		}
		return fmt.Errorf("%s: invalid URL", field)
	}
	if u.Scheme != schemePostgres && u.Scheme != schemePostgresql {
		return fmt.Errorf("%s: scheme %q must be %s or %s", field, u.Scheme, schemePostgres, schemePostgresql)
	}
	if strings.TrimSpace(u.Host) == "" {
		return fmt.Errorf("%s: host must not be empty", field)
	}
	return nil
}

func validateBrokerEntries(brokers []string, errs *[]error) {
	for i, b := range brokers {
		if strings.TrimSpace(b) == "" {
			*errs = append(*errs, fmt.Errorf("kafka.brokers[%d]: broker address must not be empty", i))
		}
	}
}

func (c *Config) validateMode(errs *[]error) {
	if !isValidMode(c.Mode) {
		*errs = append(*errs, fmt.Errorf("mode: %q must be one of %s, %s, %s, %s, %s, %s", c.Mode, ModeAll, ModeIngest, ModeConsumer, ModeCloser, ModeMigrate, ModeReplay))
	}
}

func (c *Config) validateServer(errs *[]error) {
	for _, p := range [...]struct {
		field string
		port  int
	}{
		{field: "server.grpc_port", port: c.Server.GRPCPort},
		{field: "server.metrics_port", port: c.Server.MetricsPort},
	} {
		if p.port < 0 || p.port > MaxPort {
			*errs = append(*errs, fmt.Errorf("%s: %d must be between 0 and %d", p.field, p.port, MaxPort))
		}
	}
	if c.Server.ShutdownTimeout <= 0 {
		*errs = append(*errs, fmt.Errorf("server.shutdown_timeout: %v must be positive", c.Server.ShutdownTimeout))
	}
	if c.Server.MaxStreamBatch <= 0 {
		*errs = append(*errs, fmt.Errorf("server.max_stream_batch: %d must be positive", c.Server.MaxStreamBatch))
	}
	c.validateTLS(errs)
}

func (c *Config) validateTLS(errs *[]error) {
	tlsCfg := c.Server.TLS
	if tlsCfg.InsecureDevPlaintext && !isLoopbackHost(c.Server.Host) {
		*errs = append(*errs, fmt.Errorf("server.tls.insecure_dev_plaintext: allowed only on loopback host, got %q", c.Server.Host))
	}
	hasCert := strings.TrimSpace(tlsCfg.CertFile) != ""
	hasKey := strings.TrimSpace(tlsCfg.KeyFile) != ""
	if hasCert != hasKey {
		*errs = append(*errs, errors.New("server.tls: cert_file and key_file must both be set"))
	} else if hasCert {
		validateReadableFile("server.tls.cert_file", tlsCfg.CertFile, errs)
		validateReadableFile("server.tls.key_file", tlsCfg.KeyFile, errs)
	}
	hasCA := strings.TrimSpace(tlsCfg.ClientCAFile) != ""
	if tlsCfg.RequireClientCert && !hasCA {
		*errs = append(*errs, errors.New("server.tls.client_ca_file: required when require_client_cert is enabled"))
	} else if hasCA {
		validateReadableFile("server.tls.client_ca_file", tlsCfg.ClientCAFile, errs)
	}
}

func (c *Config) validateDatabase(errs *[]error) {
	for _, u := range [...]struct {
		field, raw string
	}{
		{field: fieldDatabaseURL, raw: c.Database.URL},
		{field: fieldDatabaseMigrationURL, raw: c.Database.MigrationURL},
	} {
		if strings.TrimSpace(u.raw) != "" {
			if err := validatePostgresURL(u.field, u.raw); err != nil {
				*errs = append(*errs, err)
			}
		}
	}
	if c.Database.MaxConns <= 0 {
		*errs = append(*errs, fmt.Errorf("database.max_conns: %d must be greater than 0", c.Database.MaxConns))
	}
	if c.Database.MinConns < 0 {
		*errs = append(*errs, fmt.Errorf("database.min_conns: %d cannot be negative", c.Database.MinConns))
	}
	if c.Database.MinConns > c.Database.MaxConns {
		*errs = append(*errs, fmt.Errorf("database.min_conns (%d) cannot exceed max_conns (%d)", c.Database.MinConns, c.Database.MaxConns))
	}
	for _, d := range [...]struct {
		field string
		val   time.Duration
	}{
		{field: "database.max_conn_lifetime", val: c.Database.MaxConnLifetime},
		{field: "database.max_conn_idle_time", val: c.Database.MaxConnIdleTime},
	} {
		if d.val <= 0 {
			*errs = append(*errs, fmt.Errorf("%s: %v must be positive", d.field, d.val))
		}
	}
}

func (c *Config) validateRedis(errs *[]error) {
	if c.Redis.DB < 0 {
		*errs = append(*errs, fmt.Errorf("redis.db: %d cannot be negative", c.Redis.DB))
	}
	for _, d := range [...]struct {
		field string
		val   time.Duration
	}{
		{field: "redis.dial_timeout", val: c.Redis.DialTimeout},
		{field: "redis.read_timeout", val: c.Redis.ReadTimeout},
		{field: "redis.write_timeout", val: c.Redis.WriteTimeout},
		{field: "redis.engine_timeout", val: c.Redis.EngineTimeout},
	} {
		if d.val <= 0 {
			*errs = append(*errs, fmt.Errorf("%s: %v must be positive", d.field, d.val))
		}
	}
	if c.Redis.PoolSize <= 0 {
		*errs = append(*errs, fmt.Errorf("redis.pool_size: %d must be positive", c.Redis.PoolSize))
	}
}

func (c *Config) validateKafka(errs *[]error) {
	validateBrokerEntries(c.Kafka.Brokers, errs)
	for _, req := range [...]struct {
		field, val string
	}{
		{field: "kafka.topic", val: c.Kafka.Topic},
		{field: "kafka.consumer_group", val: c.Kafka.ConsumerGroup},
	} {
		if strings.TrimSpace(req.val) == "" {
			*errs = append(*errs, fmt.Errorf("%s: must not be empty", req.field))
		}
	}
	if c.Kafka.ProducerAcks != kafkaAcksAll && c.Kafka.ProducerAcks != kafkaAcksAllNumeric {
		*errs = append(*errs, fmt.Errorf("kafka.producer_acks: %q must be %q or %q", c.Kafka.ProducerAcks, kafkaAcksAll, kafkaAcksAllNumeric))
	}
	if c.Kafka.CommitTimeout <= 0 {
		*errs = append(*errs, fmt.Errorf("kafka.commit_timeout: %v must be positive", c.Kafka.CommitTimeout))
	}
	if c.Kafka.MaxConsumeRetries < 0 {
		*errs = append(*errs, fmt.Errorf("kafka.max_consume_retries: %d cannot be negative", c.Kafka.MaxConsumeRetries))
	}
	if c.Kafka.WorkerConcurrency <= 0 {
		*errs = append(*errs, fmt.Errorf("kafka.worker_concurrency: %d must be positive", c.Kafka.WorkerConcurrency))
	}
	if c.Kafka.ChannelBufferSize <= 0 {
		*errs = append(*errs, fmt.Errorf("kafka.channel_buffer_size: %d must be positive", c.Kafka.ChannelBufferSize))
	}
}

func (c *Config) validateCloser(errs *[]error) {
	if c.Closer.Interval <= 0 {
		*errs = append(*errs, fmt.Errorf("closer.interval: %v must be positive", c.Closer.Interval))
	}
	if c.Closer.WatermarkLag < 0 {
		*errs = append(*errs, fmt.Errorf("closer.watermark_lag: %v cannot be negative", c.Closer.WatermarkLag))
	}
	if c.Closer.BatchSize <= 0 {
		*errs = append(*errs, fmt.Errorf("closer.batch_size: %d must be positive", c.Closer.BatchSize))
	}
}

func (c *Config) validateTelemetry(errs *[]error) {
	if c.Telemetry.LogLevel != "" && !isValidLogLevel(c.Telemetry.LogLevel) {
		*errs = append(*errs, fmt.Errorf("telemetry.log_level: invalid log level %q", c.Telemetry.LogLevel))
	}
	if c.Telemetry.PprofEnabled {
		if strings.TrimSpace(c.Telemetry.PprofAddr) == "" {
			*errs = append(*errs, errors.New("telemetry.pprof_addr: must not be empty when pprof is enabled"))
			return
		}
		ap, err := netip.ParseAddrPort(c.Telemetry.PprofAddr)
		if err != nil {
			*errs = append(*errs, fmt.Errorf("telemetry.pprof_addr: invalid format %q: %w", c.Telemetry.PprofAddr, err))
			return
		}
		if ap.Port() == 0 {
			*errs = append(*errs, fmt.Errorf("telemetry.pprof_addr: port %d must be between 1 and %d", ap.Port(), MaxPort))
		}
		if !ap.Addr().IsLoopback() {
			*errs = append(*errs, fmt.Errorf("telemetry.pprof_addr: %q must be a loopback IP (127.0.0.1 or ::1)", c.Telemetry.PprofAddr))
		}
	}
}

func (c *Config) Validate() error {
	validators := [...]func(*[]error){
		c.validateMode,
		c.validateServer,
		c.validateDatabase,
		c.validateRedis,
		c.validateKafka,
		c.validateCloser,
		c.validateTelemetry,
	}
	errs := make([]error, 0, len(validators))
	for _, validate := range validators {
		validate(&errs)
	}
	return errors.Join(errs...)
}

func (c *Config) validateInfrastructure(includeFormatChecks bool) error {
	if c.Mode == ModeMigrate {
		if includeFormatChecks {
			return c.ValidateMigration()
		}
		if cmp.Or(strings.TrimSpace(c.Database.MigrationURL), strings.TrimSpace(c.Database.URL)) == "" {
			return errors.New("database.migration_url: must not be empty")
		}
		return nil
	}

	errs := make([]error, 0, infraValidationCap)
	if strings.TrimSpace(c.Database.URL) == "" {
		errs = append(errs, fmt.Errorf("%s: must not be empty", fieldDatabaseURL))
	} else if includeFormatChecks {
		if err := validatePostgresURL(fieldDatabaseURL, c.Database.URL); err != nil {
			errs = append(errs, err)
		}
	}

	needsRedis := c.Mode == "" || c.Mode == ModeAll || c.Mode == ModeIngest
	if needsRedis && strings.TrimSpace(c.Redis.Addr) == "" {
		errs = append(errs, errors.New("redis.addr: must not be empty"))
	}

	needsKafka := c.Mode == "" || c.Mode == ModeAll || c.Mode == ModeIngest || c.Mode == ModeConsumer || c.Mode == ModeCloser || c.Mode == ModeReplay
	if needsKafka {
		if len(c.Kafka.Brokers) > 0 {
			if includeFormatChecks {
				validateBrokerEntries(c.Kafka.Brokers, &errs)
			}
		} else {
			errs = append(errs, errors.New("kafka.brokers: must contain at least one broker address"))
		}
	}

	return errors.Join(errs...)
}

func (c *Config) ValidateInfrastructure() error {
	return c.validateInfrastructure(true)
}

func (c *Config) ValidateMigration() error {
	dsn := cmp.Or(strings.TrimSpace(c.Database.MigrationURL), strings.TrimSpace(c.Database.URL))
	if dsn == "" {
		return errors.New("database.migration_url: must not be empty")
	}
	return validatePostgresURL(fieldDatabaseMigrationURL, dsn)
}

func (c *Config) ValidateAll() error {
	return errors.Join(c.Validate(), c.validateInfrastructure(false))
}
