package testutil

import (
	"cmp"
	"context"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/flexer2006/lateledger/internal/config"
	"github.com/flexer2006/lateledger/internal/postgres"
)

const (
	maxModuleSearchDepth = 12
	tcpProbeTimeout      = 150 * time.Millisecond

	loopbackEphemeralAddr = "127.0.0.1:0"
	networkTCP            = "tcp"
	deployDirName         = "deploy"
	deployYAMLFile        = "lateledger.yaml"
	goModFileName         = "go.mod"

	defaultComposeHost       = "127.0.0.1"
	defaultRedisPort         = "6379"
	defaultKafkaExternalPort = "9094"

	placeholderOpen          = "${"
	placeholderReplacePrefix = "replace-with-"
	commaSep                 = ","
	uriSchemeSep             = "://"

	envMigrationURL          = "LATELEDGER_DATABASE_MIGRATION_URL"
	envLegacyPostgresURL     = "POSTGRES_URL"
	envDatabaseURL           = "LATELEDGER_DATABASE_URL"
	envLegacyDatabaseURL     = "DATABASE_URL"
	envRedisAddr             = "LATELEDGER_REDIS_ADDR"
	envLegacyRedisAddr       = "REDIS_ADDR"
	envLegacyRedisURL        = "REDIS_URL"
	envKafkaBrokers          = "LATELEDGER_KAFKA_BROKERS"
	envKafkaBroker           = "LATELEDGER_KAFKA_BROKER"
	envLegacyKafkaBrokers    = "KAFKA_BROKERS"
	envBindHost              = "BIND_HOST"
	envPostgresHostPort      = "POSTGRES_HOST_PORT"
	envRedisHostPort         = "REDIS_HOST_PORT"
	envKafkaExternalHost     = "KAFKA_EXTERNAL_HOST"
	envKafkaExternalHostPort = "KAFKA_EXTERNAL_HOST_PORT"
)

func ModuleRoot(tb testing.TB) string {
	tb.Helper()

	root := moduleRootPath()
	if root == "" {
		tb.Fatal("go.mod not found")
	}

	return root
}

func ClosedLoopbackAddr(tb testing.TB) string {
	tb.Helper()

	ln, err := new(net.ListenConfig).Listen(tb.Context(), networkTCP, loopbackEphemeralAddr)
	if err != nil {
		tb.Fatalf("listen loopback: %v", err)
	}
	addr := ln.Addr().String()
	if closeErr := ln.Close(); closeErr != nil {
		tb.Fatalf("close loopback listener: %v", closeErr)
	}

	return addr
}

func ResolvePostgresURL() string {
	if val := resolveSetting(
		[]string{envMigrationURL, envLegacyPostgresURL},
		func(cfg *config.Config) string { return cfg.Database.MigrationURL },
	); val != "" {
		return val
	}

	return ResolveAppPostgresURL()
}

func ResolveAppPostgresURL() string {
	if val := resolveSetting(
		[]string{envDatabaseURL, envLegacyDatabaseURL},
		func(cfg *config.Config) string { return cfg.Database.URL },
	); val != "" {
		return val
	}

	pgCfg := postgres.DefaultConfig()
	if host := lookupEnvFirst(envBindHost); host != "" {
		pgCfg.Host = host
	}
	if portStr := lookupEnvFirst(envPostgresHostPort); portStr != "" {
		if parsed, err := strconv.Atoi(portStr); err == nil && parsed > 0 {
			pgCfg.Port = parsed
		}
	}

	return pgCfg.DSN()
}

func ResolveRedisAddr() string {
	if val := resolveSetting(
		[]string{envRedisAddr, envLegacyRedisAddr, envLegacyRedisURL},
		func(cfg *config.Config) string { return cfg.Redis.Addr },
	); val != "" {
		return val
	}

	return net.JoinHostPort(
		cmp.Or(lookupEnvFirst(envBindHost), defaultComposeHost),
		cmp.Or(lookupEnvFirst(envRedisHostPort), defaultRedisPort),
	)
}

func ResolveKafkaBrokers() string {
	return resolveKafkaBrokersCtx(context.Background())
}

func resolveKafkaBrokersCtx(ctx context.Context) string {
	if val := resolveSettingCtx(
		ctx,
		[]string{envKafkaBrokers, envKafkaBroker, envLegacyKafkaBrokers},
		func(cfg *config.Config) string { return strings.Join(cfg.Kafka.Brokers, commaSep) },
	); val != "" {
		return val
	}

	host := cmp.Or(lookupEnvFirst(envKafkaExternalHost), lookupEnvFirst(envBindHost), defaultComposeHost)
	port := cmp.Or(lookupEnvFirst(envKafkaExternalHostPort), defaultKafkaExternalPort)
	return net.JoinHostPort(host, port)
}

func isTCPReachable(parentCtx context.Context, addr string) bool {
	ctx, cancel := context.WithTimeout(parentCtx, tcpProbeTimeout)
	defer cancel()

	conn, err := new(net.Dialer{Timeout: tcpProbeTimeout}).DialContext(ctx, networkTCP, addr)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

func isEndpointSettingReachableCtx(ctx context.Context, val string) bool {
	if strings.Contains(val, uriSchemeSep) {
		u, err := url.Parse(val)
		if err != nil || u.Host == "" {
			return false
		}
		return isTCPReachable(ctx, u.Host)
	}
	for part := range strings.SplitSeq(val, commaSep) {
		addr := strings.TrimSpace(part)
		if addr != "" && isTCPReachable(ctx, addr) {
			return true
		}
	}
	return false
}

func resolveSetting(envKeys []string, fromYAML func(*config.Config) string) string {
	return resolveSettingCtx(context.Background(), envKeys, fromYAML)
}

func resolveSettingCtx(ctx context.Context, envKeys []string, fromYAML func(*config.Config) string) string {
	if val := lookupEnvFirst(envKeys...); val != "" {
		return val
	}

	root := moduleRootPath()
	if root == "" {
		return ""
	}

	yamlPath := filepath.Join(root, deployDirName, deployYAMLFile)
	if cfg, err := config.LoadFile(yamlPath); err == nil && cfg != nil {
		if val := strings.TrimSpace(fromYAML(cfg)); isConcreteValue(val) && isEndpointSettingReachableCtx(ctx, val) {
			return val
		}
	}

	return ""
}

func lookupEnvFirst(keys ...string) string {
	for _, key := range keys {
		if val, ok := os.LookupEnv(key); ok {
			if trimmed := strings.TrimSpace(val); isConcreteValue(trimmed) {
				return trimmed
			}
		}
	}

	return ""
}

func isConcreteValue(val string) bool {
	if val == "" || strings.Contains(val, placeholderOpen) || strings.Contains(val, placeholderReplacePrefix) {
		return false
	}
	if u, err := url.Parse(val); err == nil && u.User != nil {
		if pass, ok := u.User.Password(); ok && strings.HasPrefix(pass, placeholderReplacePrefix) {
			return false
		}
	}

	return true
}

func moduleRootPath() string {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return ""
	}

	dir := filepath.Dir(file)
	for range maxModuleSearchDepth {
		if fi, err := os.Stat(filepath.Join(dir, goModFileName)); err == nil && !fi.IsDir() {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}

	return ""
}
