package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.uber.org/goleak"
)

const (
	testConfigPerm = 0o600
	synthErrSub    = "unknown subcommand"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestRun_Help(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name string
		args []string
	}{
		{name: "root_short", args: []string{"-h"}},
		{name: "root_long", args: []string{"--help"}},
		{name: "root_word", args: []string{"help"}},
		{name: "serve_short", args: []string{"serve", "-h"}},
		{name: "serve_long", args: []string{"serve", "--help"}},
		{name: "serve_word", args: []string{"serve", "help"}},
		{name: "migrate_short", args: []string{"migrate", "-h"}},
		{name: "migrate_long", args: []string{"migrate", "--help"}},
		{name: "migrate_word", args: []string{"migrate", "help"}},
		{name: "healthcheck_short", args: []string{"healthcheck", "-h"}},
		{name: "healthcheck_long", args: []string{"healthcheck", "--help"}},
		{name: "healthcheck_word", args: []string{"healthcheck", "help"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if err := run(tc.args); err != nil {
				t.Errorf("expected run(%v) to succeed with help output, got error: %v", tc.args, err)
			}
		})
	}
}

func TestRun_ErrorCases(t *testing.T) {
	t.Parallel()

	missingCfg := filepath.Join(t.TempDir(), "missing-synth-config.yaml")
	invalidMigrateCfg := filepath.Join(t.TempDir(), "invalid-migrate-synth.yaml")
	if err := os.WriteFile(invalidMigrateCfg, []byte("database:\n  url: \"\"\n"), testConfigPerm); err != nil {
		t.Fatalf("write temp migrate config: %v", err)
	}
	invalidServeCfg := filepath.Join(t.TempDir(), "invalid-serve-synth.yaml")
	if err := os.WriteFile(invalidServeCfg, []byte("server:\n  grpc_port: -1\n"), testConfigPerm); err != nil {
		t.Fatalf("write temp serve config: %v", err)
	}

	tests := [...]struct {
		name, errSubstr string
		args            []string
	}{
		{
			name:      "unknown_subcommand",
			args:      []string{"invalid_subcommand"},
			errSubstr: synthErrSub,
		},
		{
			name:      "unknown_version_subcommand",
			args:      []string{"version"},
			errSubstr: synthErrSub,
		},
		{
			name:      "default_serve_nonexistent_config_file",
			args:      []string{"--config", missingCfg},
			errSubstr: "config error",
		},
		{
			name:      "explicit_serve_invalid_config",
			args:      []string{"serve", "-c", invalidServeCfg},
			errSubstr: "config error",
		},
		{
			name:      "serve_invalid_flag",
			args:      []string{"serve", "--nonexistent-flag"},
			errSubstr: "parse flags",
		},
		{
			name:      "serve_unexpected_positional_arg",
			args:      []string{"serve", "extra-arg"},
			errSubstr: "unexpected positional arguments",
		},
		{
			name:      "migrate_nonexistent_config_file",
			args:      []string{"migrate", "-c", missingCfg},
			errSubstr: "config error",
		},
		{
			name:      "migrate_invalid_flag",
			args:      []string{"migrate", "--nonexistent-flag"},
			errSubstr: "parse flags",
		},
		{
			name:      "migrate_unexpected_positional_arg",
			args:      []string{"migrate", "extra-arg"},
			errSubstr: "unexpected positional arguments",
		},
		{
			name:      "healthcheck_invalid_flag",
			args:      []string{"healthcheck", "--nonexistent-flag"},
			errSubstr: "parse healthcheck flags",
		},
		{
			name:      "healthcheck_unexpected_positional_arg",
			args:      []string{"healthcheck", "extra-arg"},
			errSubstr: "unexpected positional arguments",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := run(tc.args)
			if err == nil {
				t.Fatalf("expected error for args %v, got nil", tc.args)
			}
			if tc.errSubstr != "" && !strings.Contains(err.Error(), tc.errSubstr) {
				t.Errorf("expected error to contain %q, got: %v", tc.errSubstr, err)
			}
		})
	}
}

func TestRun_Healthcheck(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, body, errSubstr string
		status                int
		wantErr               bool
	}{
		{
			name:    "200_ok",
			status:  http.StatusOK,
			body:    `{"status":"UP"}`,
			wantErr: false,
		},
		{
			name:      "503_unavailable",
			status:    http.StatusServiceUnavailable,
			body:      `{"status":"DOWN"}`,
			wantErr:   true,
			errSubstr: "503",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			srv.Config.BaseContext = func(net.Listener) context.Context {
				return t.Context()
			}
			srv.Start()

			err := run([]string{"healthcheck", "-url", srv.URL})
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected healthcheck error for status %d, got nil", tc.status)
				}
				if tc.errSubstr != "" && !strings.Contains(err.Error(), tc.errSubstr) {
					t.Errorf("expected error to mention %q, got: %v", tc.errSubstr, err)
				}
				return
			}
			if err != nil {
				t.Errorf("expected healthcheck to succeed against %d, got: %v", tc.status, err)
			}
		})
	}
}
