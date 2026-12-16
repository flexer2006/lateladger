package server

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/flexer2006/lateledger/internal/config"
	"github.com/flexer2006/lateledger/internal/kafka"
	"github.com/flexer2006/lateledger/internal/postgres"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

const (
	subcmdServe       = "serve"
	subcmdMigrate     = "migrate"
	subcmdHealthcheck = "healthcheck"
	subcmdReplay      = "replay"
	subcmdHelp        = "help"

	flagHelpShort  = "-h"
	flagHelpLong   = "--help"
	flagConfig     = "config"
	flagConfigSh   = "c"
	flagMode       = "mode"
	flagURL        = "url"
	flagTopic      = "topic"
	flagPartition  = "partition"
	flagFromOffset = "from-offset"
	flagToOffset   = "to-offset"
	flagFromTime   = "from-time"
	flagToTime     = "to-time"
	flagDryRun     = "dry-run"
	flagPrefix     = "-"
	flagConfigDesc = "Path to YAML configuration file"
	flagModeDesc   = "Runtime mode (all|ingest|consumer|closer|migrate|replay)"
	flagURLDesc    = "Health check URL to query"

	wildcardIPv4    = "0.0.0.0"
	wildcardIPv6    = "::"
	wildcardIPv6Brk = "[::]"
	ipv6BracketSet  = "[]"

	healthcheckScheme         = "http"
	healthcheckPath           = "/healthz"
	defaultLoopbackHost       = "127.0.0.1"
	defaultHealthcheckTimeout = 3 * time.Second

	usageText = "Usage: lateledger [serve|migrate|healthcheck|replay] [options]\n" +
		"Commands:\n" +
		"  serve        Start the Lateledger gRPC, Kafka, Closer, and Telemetry engine (default)\n" +
		"  migrate      Execute PostgreSQL database migrations and exit\n" +
		"  healthcheck  Probe HTTP health status of a running Lateledger instance\n" +
		"  replay       Replay Kafka usage events into PostgreSQL idempotently\n" +
		"Flags:\n" +
		"  -c, --config string  Path to YAML configuration file\n" +
		"  --mode string        Runtime mode (all|ingest|consumer|closer|migrate|replay)\n" +
		"  --url string         Health check URL to query\n"
)

func RunCLI(ctx context.Context, args []string) error {
	subcmd, subArgs := parseSubcommand(args)
	switch subcmd {
	case subcmdHelp:
		return PrintUsage()
	case subcmdHealthcheck:
		return runHealthcheck(ctx, subArgs)
	case subcmdReplay:
		return runReplay(ctx, subArgs)
	case subcmdMigrate:
		cfg, showHelp, err := loadConfigFromFlags(subcmdMigrate, subArgs)
		if err != nil {
			return err
		}
		if showHelp {
			return PrintUsage()
		}
		if valErr := cfg.ValidateMigration(); valErr != nil {
			return fmt.Errorf("config error: %w", valErr)
		}
		return postgres.RunMigrationsFromConfig(ctx, cfg)
	case subcmdServe:
		cfg, showHelp, err := loadConfigFromFlags(subcmdServe, subArgs)
		if err != nil {
			return err
		}
		if showHelp {
			return PrintUsage()
		}
		switch cfg.Mode {
		case config.ModeMigrate:
			if valErr := cfg.ValidateMigration(); valErr != nil {
				return fmt.Errorf("config error: %w", valErr)
			}
			return postgres.RunMigrationsFromConfig(ctx, cfg)
		case config.ModeReplay:
			return fmt.Errorf("mode %q requires the replay subcommand", config.ModeReplay)
		default:
			if valErr := cfg.ValidateInfrastructure(); valErr != nil {
				return fmt.Errorf("config error: %w", valErr)
			}
			return Run(ctx, cfg)
		}
	default:
		return fmt.Errorf("unknown subcommand %q (valid: %s, %s, %s, %s)", subcmd, subcmdServe, subcmdMigrate, subcmdHealthcheck, subcmdReplay)
	}
}

func loadConfigFromFlags(subcmd string, args []string) (*config.Config, bool, error) {
	fs := flag.NewFlagSet(subcmd, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var configPath, modeOverride string
	fs.StringVar(&configPath, flagConfig, "", flagConfigDesc)
	fs.StringVar(&configPath, flagConfigSh, "", flagConfigDesc)
	fs.StringVar(&modeOverride, flagMode, "", flagModeDesc)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil, true, nil
		}
		return nil, false, fmt.Errorf("parse flags: %w", err)
	}
	if fs.NArg() > 0 {
		return nil, false, fmt.Errorf("unexpected positional arguments for %s: %v", subcmd, fs.Args())
	}

	modeSet := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == flagMode {
			modeSet = true
		}
	})

	var (
		cfg *config.Config
		err error
	)
	if configPath != "" {
		cfg, err = config.LoadFile(configPath)
	} else {
		cfg, err = config.Load()
	}
	if err != nil {
		return nil, false, fmt.Errorf("config error: %w", err)
	}
	if modeSet {
		cfg.Mode = modeOverride
		if valErr := cfg.Validate(); valErr != nil {
			return nil, false, fmt.Errorf("config error: %w", valErr)
		}
	}
	return cfg, false, nil
}

func isHelpToken(arg string) bool {
	return arg == flagHelpShort || arg == flagHelpLong || arg == subcmdHelp
}

func parseSubcommand(args []string) (string, []string) {
	if len(args) == 0 {
		return subcmdServe, args
	}
	if isHelpToken(args[0]) {
		return subcmdHelp, nil
	}
	if !strings.HasPrefix(args[0], flagPrefix) {
		subcmd := args[0]
		subArgs := args[1:]
		if len(subArgs) > 0 && isHelpToken(subArgs[0]) {
			return subcmdHelp, nil
		}
		return subcmd, subArgs
	}
	return subcmdServe, args
}

func healthcheckHost(host string) string {
	trimmed := strings.TrimSpace(host)
	switch trimmed {
	case "", wildcardIPv4, wildcardIPv6, wildcardIPv6Brk:
		return defaultLoopbackHost
	default:
		return strings.Trim(trimmed, ipv6BracketSet)
	}
}

func buildHealthcheckURL(host string, metricsPort int) string {
	u := url.URL{
		Scheme: healthcheckScheme,
		Host:   net.JoinHostPort(healthcheckHost(host), strconv.Itoa(metricsPort)),
		Path:   healthcheckPath,
	}
	return u.String()
}

func runHealthcheck(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet(subcmdHealthcheck, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var (
		targetURL  string
		configPath string
	)
	fs.StringVar(&targetURL, flagURL, "", flagURLDesc)
	fs.StringVar(&configPath, flagConfig, "", flagConfigDesc)
	fs.StringVar(&configPath, flagConfigSh, "", flagConfigDesc)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return PrintUsage()
		}
		return fmt.Errorf("parse healthcheck flags: %w", err)
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments for %s: %v", subcmdHealthcheck, fs.Args())
	}

	if strings.TrimSpace(targetURL) == "" {
		var (
			cfg *config.Config
			err error
		)
		if configPath != "" {
			cfg, err = config.LoadFile(configPath)
		} else {
			cfg, err = config.Load()
		}
		if err != nil {
			return fmt.Errorf("config error: %w", err)
		}
		targetURL = buildHealthcheckURL(cfg.Server.Host, cfg.Server.MetricsPort)
	}

	return probeHealth(ctx, targetURL)
}

func probeHealth(ctx context.Context, targetURL string) error {
	client := new(http.Client{
		Timeout: defaultHealthcheckTimeout,
	})

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return fmt.Errorf("create healthcheck request: %w", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("healthcheck request failed: %w", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("healthcheck returned non-200 status: %d", resp.StatusCode)
	}

	return nil
}

func PrintUsage() error {
	_, err := fmt.Fprint(os.Stdout, usageText)
	return err
}

func runReplay(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet(subcmdReplay, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var (
		configPath, topic, fromTimeStr, toTimeStr string
		partition                                 int
		fromOffset, toOffset                      int64
		dryRun                                    bool
	)
	fs.StringVar(&configPath, flagConfig, "", flagConfigDesc)
	fs.StringVar(&configPath, flagConfigSh, "", flagConfigDesc)
	fs.StringVar(&topic, flagTopic, "", "Kafka topic override")
	fs.IntVar(&partition, flagPartition, -1, "Partition to replay (-1 for all partitions)")
	fs.Int64Var(&fromOffset, flagFromOffset, 0, "Inclusive start offset")
	fs.Int64Var(&toOffset, flagToOffset, -1, "Inclusive end offset (-1 for end of partition)")
	fs.StringVar(&fromTimeStr, flagFromTime, "", "RFC3339 inclusive start time")
	fs.StringVar(&toTimeStr, flagToTime, "", "RFC3339 inclusive end time")
	fs.BoolVar(&dryRun, flagDryRun, false, "Scan and decode records without persisting to PostgreSQL")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return PrintUsage()
		}
		return fmt.Errorf("parse replay flags: %w", err)
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments for %s: %v", subcmdReplay, fs.Args())
	}

	var opts kafka.ReplayOptions
	opts.Topic = strings.TrimSpace(topic)
	opts.FromOffset = fromOffset
	opts.DryRun = dryRun
	if partition >= 0 {
		if partition > math.MaxInt32 {
			return fmt.Errorf("invalid --%s %d: exceeds int32 range", flagPartition, partition)
		}
		opts.Partition = int32(partition)
		opts.HasPartition = true
	}
	if toOffset < -1 {
		return fmt.Errorf("invalid --%s %d: must be >= -1", flagToOffset, toOffset)
	}
	if toOffset >= 0 {
		opts.ToOffset = toOffset
		opts.HasToOff = true
	}
	if strings.TrimSpace(fromTimeStr) != "" {
		t, err := time.Parse(time.RFC3339, strings.TrimSpace(fromTimeStr))
		if err != nil {
			return fmt.Errorf("invalid --%s %q: %w", flagFromTime, fromTimeStr, err)
		}
		opts.FromTime = t.UTC()
	}
	if strings.TrimSpace(toTimeStr) != "" {
		t, err := time.Parse(time.RFC3339, strings.TrimSpace(toTimeStr))
		if err != nil {
			return fmt.Errorf("invalid --%s %q: %w", flagToTime, toTimeStr, err)
		}
		opts.ToTime = t.UTC()
	}

	var (
		cfg *config.Config
		err error
	)
	if configPath != "" {
		cfg, err = config.LoadFile(configPath)
	} else {
		cfg, err = config.Load()
	}
	if err != nil {
		return fmt.Errorf("config error: %w", err)
	}
	if strings.TrimSpace(cfg.Database.URL) == "" {
		return errors.New("config error: database.url: must not be empty")
	}
	if len(cfg.Kafka.Brokers) == 0 {
		return errors.New("config error: kafka.brokers: must contain at least one broker address")
	}

	logger, err := telemetry.NewLogger(cfg.Telemetry.LogLevel)
	if err != nil {
		return fmt.Errorf("failed initializing logger: %w", err)
	}
	defer func() {
		_ = telemetry.SyncLogger(logger)
	}()

	dbPool, err := openDatabasePool(ctx, cfg, nil)
	if err != nil {
		return err
	}
	defer dbPool.Close()

	repo := postgres.NewRepository(dbPool)
	consumerCfg := kafka.DefaultConsumerConfig()
	consumerCfg.Brokers = cfg.Kafka.Brokers
	consumerCfg.Topic = cfg.Kafka.Topic
	consumerCfg.ConsumerGroup = cfg.Kafka.ConsumerGroup
	consumerCfg.ClientID = cfg.Kafka.ClientID
	consumerCfg.CommitTimeout = cfg.Kafka.CommitTimeout

	runner, err := kafka.NewReplayRunner(consumerCfg, repo, kafka.NewJSONCodec(), logger)
	if err != nil {
		return fmt.Errorf("initialize replay runner: %w", err)
	}
	res, err := runner.Run(ctx, opts)
	if err != nil {
		return fmt.Errorf("replay failed: %w", err)
	}
	logger.Info("kafka replay completed",
		zap.Int64("scanned", res.RecordsScanned),
		zap.Int64("applied", res.RecordsApplied),
		zap.Int64("duplicates_skipped", res.DuplicatesSkipped),
		zap.Int64("late_adjusted", res.LateAdjusted),
		zap.Int64("corrupt_skipped", res.CorruptSkipped))
	return nil
}
