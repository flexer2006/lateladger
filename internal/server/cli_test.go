package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestParseSubcommand(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, wantCmd  string
		args, wantArgs []string
	}{
		{name: "empty_defaults_to_serve", args: nil, wantCmd: subcmdServe, wantArgs: nil},
		{name: "flag_only_defaults_to_serve", args: []string{"-c", "cfg.yaml"}, wantCmd: subcmdServe, wantArgs: []string{"-c", "cfg.yaml"}},
		{name: "explicit_serve", args: []string{"serve", "-c", "cfg.yaml"}, wantCmd: subcmdServe, wantArgs: []string{"-c", "cfg.yaml"}},
		{name: "explicit_migrate", args: []string{"migrate", "--config", "cfg.yaml"}, wantCmd: subcmdMigrate, wantArgs: []string{"--config", "cfg.yaml"}},
		{name: "explicit_healthcheck", args: []string{"healthcheck", "-url", "http://127.0.0.1:9090/healthz"}, wantCmd: subcmdHealthcheck, wantArgs: []string{"-url", "http://127.0.0.1:9090/healthz"}},
		{name: "explicit_replay", args: []string{"replay", "-c", "cfg.yaml", "--dry-run"}, wantCmd: "replay", wantArgs: []string{"-c", "cfg.yaml", "--dry-run"}},
		{name: "root_help_word", args: []string{"help"}, wantCmd: subcmdHelp, wantArgs: nil},
		{name: "root_help_short", args: []string{"-h"}, wantCmd: subcmdHelp, wantArgs: nil},
		{name: "root_help_long", args: []string{"--help"}, wantCmd: subcmdHelp, wantArgs: nil},
		{name: "subcmd_help_short", args: []string{"migrate", "-h"}, wantCmd: subcmdHelp, wantArgs: nil},
		{name: "subcmd_help_long", args: []string{"serve", "--help"}, wantCmd: subcmdHelp, wantArgs: nil},
		{name: "subcmd_help_word", args: []string{"healthcheck", "help"}, wantCmd: subcmdHelp, wantArgs: nil},
		{name: "unknown_version", args: []string{"version"}, wantCmd: "version", wantArgs: []string{}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			gotCmd, gotArgs := parseSubcommand(tc.args)
			if gotCmd != tc.wantCmd {
				t.Fatalf("parseSubcommand(%v) cmd = %q, want %q", tc.args, gotCmd, tc.wantCmd)
			}
			if !slices.Equal(gotArgs, tc.wantArgs) {
				t.Fatalf("parseSubcommand(%v) args = %v, want %v", tc.args, gotArgs, tc.wantArgs)
			}
		})
	}
}

func TestRunCLI_DispatchAndValidation(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	missingCfg := filepath.Join(tmpDir, "missing-synth.yaml")

	invalidInfraCfg := filepath.Join(tmpDir, "invalid-infra-synth.yaml")
	if err := os.WriteFile(invalidInfraCfg, []byte("database:\n  url: \"not-a-postgres-dsn\"\n"), testFileModePrivate); err != nil {
		t.Fatalf("write invalid infra config: %v", err)
	}

	emptyValidCfg := filepath.Join(tmpDir, "empty-valid-synth.yaml")
	if err := os.WriteFile(emptyValidCfg, []byte("mode: all\n"), testFileModePrivate); err != nil {
		t.Fatalf("write empty valid config: %v", err)
	}

	invalidYAML := filepath.Join(tmpDir, "malformed-synth.yaml")
	if err := os.WriteFile(invalidYAML, []byte("server:\n  grpc_port: [not-an-int]\n"), testFileModePrivate); err != nil {
		t.Fatalf("write malformed config: %v", err)
	}

	const synthRedactValue = "redact-synth-migrate-001"
	unreachableMigrateCfg := filepath.Join(tmpDir, "unreachable-migrate-synth.yaml")
	unreachableYAML := "database:\n  url: \"postgres://role-synth:" + synthRedactValue + "@127.0.0.1:59997/db_synth?sslmode=disable\"\nkafka:\n  brokers:\n    - \"127.0.0.1:59996\"\n"
	if err := os.WriteFile(unreachableMigrateCfg, []byte(unreachableYAML), testFileModePrivate); err != nil {
		t.Fatalf("write unreachable migrate config: %v", err)
	}

	noBrokersCfg := filepath.Join(tmpDir, "no-brokers-synth.yaml")
	noBrokersYAML := "database:\n  url: \"postgres://role-synth:" + synthRedactValue + "@127.0.0.1:59997/db_synth?sslmode=disable\"\nkafka:\n  brokers: []\n"
	if err := os.WriteFile(noBrokersCfg, []byte(noBrokersYAML), testFileModePrivate); err != nil {
		t.Fatalf("write no brokers config: %v", err)
	}

	tests := [...]struct {
		name, wantErrSub, forbidSubstr string
		args                           []string
		wantErr                        bool
	}{
		{name: "help_root", args: []string{"help"}},
		{name: "help_short", args: []string{"-h"}},
		{name: "help_long", args: []string{"--help"}},
		{name: "serve_flag_help_after_flag", args: []string{"serve", "-c", missingCfg, "-h"}},
		{name: "migrate_flag_help_after_flag", args: []string{"migrate", "-c", missingCfg, "-h"}},
		{name: "healthcheck_flag_help_after_flag", args: []string{"healthcheck", "-c", missingCfg, "-h"}},
		{
			name:       "unknown_subcommand_version",
			args:       []string{"version"},
			wantErr:    true,
			wantErrSub: "unknown subcommand",
		},
		{
			name:       "unknown_subcommand_other",
			args:       []string{"status"},
			wantErr:    true,
			wantErrSub: "unknown subcommand",
		},
		{
			name:       "serve_missing_config",
			args:       []string{"serve", "-c", missingCfg},
			wantErr:    true,
			wantErrSub: "config error",
		},
		{
			name:       "serve_malformed_yaml",
			args:       []string{"serve", "--config", invalidYAML},
			wantErr:    true,
			wantErrSub: "config error",
		},
		{
			name:       "serve_invalid_infra_config",
			args:       []string{"serve", "-c", invalidInfraCfg},
			wantErr:    true,
			wantErrSub: "config error",
		},
		{
			name:       "serve_invalid_flag",
			args:       []string{"serve", "--bogus-flag"},
			wantErr:    true,
			wantErrSub: "parse flags",
		},
		{
			name:       "serve_unexpected_positional_arg",
			args:       []string{"serve", "unexpected-arg"},
			wantErr:    true,
			wantErrSub: "unexpected positional arguments",
		},
		{
			name:       "default_serve_invalid_flag",
			args:       []string{"--bogus-flag"},
			wantErr:    true,
			wantErrSub: "parse flags",
		},
		{
			name:       "migrate_missing_config",
			args:       []string{"migrate", "-c", missingCfg},
			wantErr:    true,
			wantErrSub: "config error",
		},
		{
			name:       "migrate_invalid_config",
			args:       []string{"migrate", "-c", invalidInfraCfg},
			wantErr:    true,
			wantErrSub: "config error",
		},
		{
			name:         "migrate_unreachable_db_redacts_secret",
			args:         []string{"migrate", "-c", unreachableMigrateCfg},
			wantErr:      true,
			wantErrSub:   "migration",
			forbidSubstr: synthRedactValue,
		},
		{
			name:       "migrate_invalid_flag",
			args:       []string{"migrate", "--bogus-flag"},
			wantErr:    true,
			wantErrSub: "parse flags",
		},
		{
			name:       "migrate_unexpected_positional_arg",
			args:       []string{"migrate", "unexpected-arg"},
			wantErr:    true,
			wantErrSub: "unexpected positional arguments",
		},
		{
			name:       "healthcheck_invalid_flag",
			args:       []string{"healthcheck", "--bogus-flag"},
			wantErr:    true,
			wantErrSub: "parse healthcheck flags",
		},
		{
			name:       "healthcheck_unexpected_positional_arg",
			args:       []string{"healthcheck", "unexpected-arg"},
			wantErr:    true,
			wantErrSub: "unexpected positional arguments",
		},
		{
			name:       "healthcheck_missing_config",
			args:       []string{"healthcheck", "-c", missingCfg},
			wantErr:    true,
			wantErrSub: "config error",
		},
		{
			name:       "healthcheck_invalid_url_syntax",
			args:       []string{"healthcheck", "-url", "://bad-url"},
			wantErr:    true,
			wantErrSub: "create healthcheck request",
		},
		{
			name:       "serve_mode_flag_invalid_mode",
			args:       []string{"serve", "--mode", "bogus", "-c", emptyValidCfg},
			wantErr:    true,
			wantErrSub: "mode:",
		},
		{
			name:       "serve_mode_flag_valid_reaches_infra_validation",
			args:       []string{"serve", "--mode", "closer", "-c", emptyValidCfg},
			wantErr:    true,
			wantErrSub: "database.url",
		},
		{
			name:       "serve_mode_flag_replay_requires_replay_subcommand",
			args:       []string{"serve", "--mode", "replay", "-c", emptyValidCfg},
			wantErr:    true,
			wantErrSub: "requires the replay subcommand",
		},
		{
			name:       "serve_mode_flag_migrate_validates_migration",
			args:       []string{"serve", "--mode", "migrate", "-c", emptyValidCfg},
			wantErr:    true,
			wantErrSub: "database.migration_url",
		},
		{
			name: "replay_help",
			args: []string{"replay", "-h"},
		},
		{
			name:       "replay_invalid_flag",
			args:       []string{"replay", "--bogus-flag"},
			wantErr:    true,
			wantErrSub: "parse replay flags",
		},
		{
			name:       "replay_positional_arg",
			args:       []string{"replay", "extra-arg"},
			wantErr:    true,
			wantErrSub: "unexpected positional arguments",
		},
		{
			name:       "replay_invalid_from_time",
			args:       []string{"replay", "--from-time", "not-a-timestamp"},
			wantErr:    true,
			wantErrSub: "invalid --from-time",
		},
		{
			name:       "replay_invalid_to_time",
			args:       []string{"replay", "--to-time", "not-a-timestamp"},
			wantErr:    true,
			wantErrSub: "invalid --to-time",
		},
		{
			name:       "replay_partition_overflow",
			args:       []string{"replay", "--partition", "99999999999"},
			wantErr:    true,
			wantErrSub: "exceeds int32 range",
		},
		{
			name:       "replay_negative_to_offset",
			args:       []string{"replay", "--to-offset", "-2"},
			wantErr:    true,
			wantErrSub: "must be >= -1",
		},
		{
			name:       "replay_missing_db_url",
			args:       []string{"replay", "-c", emptyValidCfg},
			wantErr:    true,
			wantErrSub: "database.url",
		},
		{
			name:       "replay_missing_config",
			args:       []string{"replay", "-c", missingCfg},
			wantErr:    true,
			wantErrSub: "config error",
		},
		{
			name:       "replay_invalid_config",
			args:       []string{"replay", "-c", invalidInfraCfg},
			wantErr:    true,
			wantErrSub: "config error",
		},
		{
			name:       "replay_missing_brokers",
			args:       []string{"replay", "-c", noBrokersCfg},
			wantErr:    true,
			wantErrSub: "config error",
		},
		{
			name:         "replay_with_all_flags_reaches_runner",
			args:         []string{"replay", "-c", unreachableMigrateCfg, "--topic", "usage.events", "--partition", "0", "--from-offset", "0", "--to-offset", "10", "--from-time", "2026-01-01T00:00:00Z", "--to-time", "2026-01-01T01:00:00Z", "--dry-run"},
			wantErr:      true,
			wantErrSub:   "replay failed",
			forbidSubstr: synthRedactValue,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			t.Cleanup(cancel)

			err := RunCLI(ctx, tc.args)
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("RunCLI(%v) unexpected error: %v", tc.args, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("RunCLI(%v) expected error containing %q, got nil", tc.args, tc.wantErrSub)
			}
			if tc.wantErrSub != "" && !strings.Contains(err.Error(), tc.wantErrSub) {
				t.Errorf("RunCLI(%v) error = %q, want substring %q", tc.args, err.Error(), tc.wantErrSub)
			}
			if tc.forbidSubstr != "" && strings.Contains(err.Error(), tc.forbidSubstr) {
				t.Fatalf("RunCLI(%v) leaked forbidden secret %q in error: %v", tc.args, tc.forbidSubstr, err)
			}
		})
	}
}

func TestRunCLI_HealthcheckURL(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name       string
		statusCode int
		wantErr    bool
	}{
		{name: "status_200_ok", statusCode: http.StatusOK},
		{name: "status_503_fails", statusCode: http.StatusServiceUnavailable, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.statusCode)
			}))
			srv.Start()

			err := RunCLI(t.Context(), []string{"healthcheck", "-url", srv.URL})
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for status %d, got nil", tc.statusCode)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for status %d: %v", tc.statusCode, err)
			}
		})
	}
}
