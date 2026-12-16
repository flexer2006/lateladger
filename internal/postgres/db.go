package postgres

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/flexer2006/lateledger/internal/config"
	"github.com/flexer2006/lateledger/migrations"
)

const (
	DefaultHost                        = "localhost"
	DefaultPort                        = 5432
	DefaultUser                        = "lateledger_app"
	defaultPassword                    = ""
	DefaultDatabase                    = "lateledger"
	DefaultSSLMode                     = "disable"
	DefaultMaxConns              int32 = 25
	DefaultMinConns              int32 = 5
	DefaultMaxConnLifetime             = 15 * time.Minute
	DefaultMaxConnLifetimeJitter       = 2 * time.Minute
	DefaultMaxConnIdleTime             = 5 * time.Minute
	DefaultHealthCheckPeriod           = 1 * time.Minute
	DefaultPingTimeout                 = 5 * time.Second

	postgresScheme         = "postgres://"
	postgresqlScheme       = "postgresql://"
	redactedPlaceholder    = "[REDACTED]"
	uriDelimiterChars      = " \t\r\n\"'"
	uriAuthorityEndChars   = "/?#"
	uriUserInfoSeparator   = "@"
	uriCredentialSeparator = ":"

	errMsgNilConfig            = "config cannot be nil"
	errMsgInvalidMigrationDSN  = "failed to connect for migration: invalid database DSN"
	errPrefixValidateMigration = "failed to validate migration config"
	errPrefixConnectMigration  = "failed to connect for migration"
	errPrefixMigrationFailed   = "migration failed"
)

var postgresURISchemes = [...]string{postgresqlScheme, postgresScheme}

type Config struct {
	Host, User, Password, Database, SSLMode                                                 string
	MaxConnLifetime, MaxConnLifetimeJitter, MaxConnIdleTime, HealthCheckPeriod, PingTimeout time.Duration
	Port                                                                                    int
	MaxConns, MinConns                                                                      int32
}

func DefaultConfig() Config {
	return Config{
		Host:                  DefaultHost,
		Port:                  DefaultPort,
		User:                  DefaultUser,
		Password:              defaultPassword,
		Database:              DefaultDatabase,
		SSLMode:               DefaultSSLMode,
		MaxConns:              DefaultMaxConns,
		MinConns:              DefaultMinConns,
		MaxConnLifetime:       DefaultMaxConnLifetime,
		MaxConnLifetimeJitter: DefaultMaxConnLifetimeJitter,
		MaxConnIdleTime:       DefaultMaxConnIdleTime,
		HealthCheckPeriod:     DefaultHealthCheckPeriod,
		PingTimeout:           DefaultPingTimeout,
	}
}

func (c Config) DSN() string {
	creds := ""
	if c.User != "" || c.Password != "" {
		creds = url.UserPassword(c.User, c.Password).String() + uriUserInfoSeparator
	}
	return fmt.Sprintf("postgres://%s%s:%d/%s?sslmode=%s",
		creds, c.Host, c.Port, url.PathEscape(c.Database), url.QueryEscape(c.SSLMode))
}

func SanitizeConnError(prefix string, err error, secrets ...string) error {
	if err == nil {
		return nil
	}
	msg := scrubPostgresURICredentials(err.Error())
	for _, secret := range secrets {
		if secret != "" {
			msg = strings.ReplaceAll(msg, secret, redactedPlaceholder)
		}
	}
	return fmt.Errorf("%s: %s", prefix, msg)
}

func scrubPostgresURICredentials(s string) string {
	for _, scheme := range postgresURISchemes {
		var out strings.Builder
		written := 0
		searchPos := 0
		for searchPos < len(s) {
			relIdx := strings.Index(s[searchPos:], scheme)
			if relIdx == -1 {
				break
			}
			schemeStart := searchPos + relIdx
			afterSchemeStart := schemeStart + len(scheme)
			rest := s[afterSchemeStart:]
			endIdx := strings.IndexAny(rest, uriDelimiterChars)
			if endIdx == -1 {
				endIdx = len(rest)
			}
			authorityAndPath := rest[:endIdx]
			if redacted, changed := redactURIAuthorityPassword(authorityAndPath); changed {
				if out.Len() == 0 {
					out.Grow(len(s))
				}
				out.WriteString(s[written:afterSchemeStart])
				out.WriteString(redacted)
				written = afterSchemeStart + endIdx
			}
			searchPos = afterSchemeStart + endIdx
		}
		if written > 0 {
			out.WriteString(s[written:])
			s = out.String()
		}
	}
	return s
}

func redactURIAuthorityPassword(authorityAndPath string) (string, bool) {
	authority := authorityAndPath
	suffix := ""
	if sepIdx := strings.IndexAny(authorityAndPath, uriAuthorityEndChars); sepIdx != -1 {
		authority = authorityAndPath[:sepIdx]
		suffix = authorityAndPath[sepIdx:]
	}
	userInfo, hostPart, hasAt := strings.CutLast(authority, uriUserInfoSeparator)
	if !hasAt {
		return authorityAndPath, false
	}
	user, pass, hasColon := strings.Cut(userInfo, uriCredentialSeparator)
	if !hasColon || pass == redactedPlaceholder {
		return authorityAndPath, false
	}
	return user + uriCredentialSeparator + redactedPlaceholder + uriUserInfoSeparator + hostPart + suffix, true
}

func migrationChecksumHex(sqlText string) string {
	sum := sha256.Sum256([]byte(sqlText))
	return hex.EncodeToString(sum[:])
}

func MigrateAll(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return errors.New(errMsgNilPool)
	}
	if _, err := execTraced(ctx, pool, createSchemaMigrationsSQL); err != nil {
		return fmt.Errorf("failed ensuring schema_migrations table: %w", err)
	}

	for _, m := range migrations.All {
		checksum := migrationChecksumHex(m.UpSQL)
		err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
			var existing string
			qErr := queryRowTraced(ctx, tx, selectMigrationChecksumSQL, m.Version).Scan(&existing)
			switch {
			case qErr == nil:
				if existing != checksum {
					return fmt.Errorf("migration %d (%s) checksum mismatch: applied=%s local=%s", m.Version, m.Name, existing, checksum)
				}
				return nil
			case !errors.Is(qErr, pgx.ErrNoRows):
				return fmt.Errorf("failed checking schema_migrations for version %d: %w", m.Version, qErr)
			}

			applySQL := true
			if m.Version == 1 {
				var hasTenants bool
				if tErr := queryRowTraced(ctx, tx, checkTenantsTableSQL).Scan(&hasTenants); tErr != nil {
					return fmt.Errorf("failed checking existing tenants table: %w", tErr)
				}
				if hasTenants {
					applySQL = false
				}
			}

			if applySQL {
				if _, execErr := execTraced(ctx, tx, m.UpSQL); execErr != nil {
					return fmt.Errorf("migration %d (%s) execution failed: %w", m.Version, m.Name, execErr)
				}
			}
			if _, insErr := execTraced(ctx, tx, insertSchemaMigrationSQL, m.Version, m.Name, checksum); insErr != nil {
				return fmt.Errorf("failed recording migration %d (%s): %w", m.Version, m.Name, insErr)
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func RunMigrationsFromConfig(ctx context.Context, cfg *config.Config) error {
	if cfg == nil {
		return errors.New(errMsgNilConfig)
	}
	if err := cfg.ValidateMigration(); err != nil {
		return SanitizeConnError(errPrefixValidateMigration, err)
	}
	dsn := cmp.Or(strings.TrimSpace(cfg.Database.MigrationURL), strings.TrimSpace(cfg.Database.URL))

	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return errors.New(errMsgInvalidMigrationDSN)
	}
	poolCfg.PingTimeout = DefaultPingTimeout

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return SanitizeConnError(errPrefixConnectMigration, err, poolCfg.ConnConfig.Password)
	}
	defer pool.Close()

	if migErr := MigrateAll(ctx, pool); migErr != nil {
		return SanitizeConnError(errPrefixMigrationFailed, migErr, poolCfg.ConnConfig.Password)
	}
	return nil
}
