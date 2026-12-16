package telemetry

import (
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"
)

func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	lis, err := new(net.ListenConfig).Listen(t.Context(), networkTCP, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to probe ephemeral loopback port: %v", err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	return addr
}

func TestValidateLoopbackAddr(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, addr string
		wantErr    bool
	}{
		{name: "ipv4_loopback", addr: "127.0.0.1:6060", wantErr: false},
		{name: "ipv4_loopback_alt", addr: "127.0.0.2:8080", wantErr: false},
		{name: "ipv6_loopback", addr: "[::1]:6060", wantErr: false},
		{name: "ipv4_unspecified", addr: "0.0.0.0:6060", wantErr: true},
		{name: "ipv6_unspecified", addr: "[::]:6060", wantErr: true},
		{name: "empty_host", addr: ":6060", wantErr: true},
		{name: "testnet1_ip", addr: "192.0.2.1:6060", wantErr: true},
		{name: "testnet2_ip", addr: "198.51.100.1:6060", wantErr: true},
		{name: "testnet3_ip", addr: "203.0.113.10:6060", wantErr: true},
		{name: "malformed", addr: "invalid", wantErr: true},
		{name: "empty", addr: "", wantErr: true},
		{name: "zero_port", addr: "127.0.0.1:0", wantErr: true},
		{name: "port_too_high", addr: "127.0.0.1:70000", wantErr: true},
		{name: "negative_port", addr: "127.0.0.1:-1", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateLoopbackAddr(tt.addr)
			if tt.wantErr && err == nil {
				t.Errorf("expected %q to be rejected, got nil", tt.addr)
			}
			if !tt.wantErr && err != nil {
				t.Errorf("expected %q to be valid loopback, got error: %v", tt.addr, err)
			}
		})
	}
}

func TestPprofServer_Success(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, path, wantBody string
	}{
		{
			name:     "pprof_index_serves_and_shuts_down",
			path:     pprofIndexPath,
			wantBody: "profiles",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, err := NewPprofServer(t.Context(), freeLoopbackAddr(t), zap.NewNop())
			if err != nil {
				t.Fatalf("failed to create pprof server: %v", err)
			}

			errCh := make(chan error, 1)
			var shutdownOnce sync.Once
			shutdown := func() {
				shutdownOnce.Do(func() {
					shutdownTestServer(t, srv, errCh)
				})
			}
			go func() {
				errCh <- srv.Start()
			}()
			t.Cleanup(shutdown)

			addr := srv.Addr()
			if addr == "" {
				t.Fatal("expected non-empty addr")
			}

			client := new(http.Client{Timeout: 2 * time.Second})
			t.Cleanup(client.CloseIdleConnections)
			url := "http://" + addr + tt.path

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
			if err != nil {
				t.Fatalf("failed to create request: %v", err)
			}

			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("failed to GET %s: %v", tt.path, err)
			}
			defer func() { _ = resp.Body.Close() }()

			if resp.StatusCode != http.StatusOK {
				t.Errorf("expected status 200 OK, got %d", resp.StatusCode)
			}

			body, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatalf("failed to read response body: %v", err)
			}
			if !strings.Contains(string(body), tt.wantBody) {
				t.Errorf("expected response to contain %q, got: %s", tt.wantBody, string(body))
			}

			client.CloseIdleConnections()
			shutdown()

			postReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
			if err != nil {
				t.Fatalf("failed to create post-shutdown request: %v", err)
			}
			if postResp, postErr := client.Do(postReq); postErr == nil {
				_ = postResp.Body.Close()
				t.Errorf("expected GET %s to fail after Shutdown, got nil error", tt.path)
			}
		})
	}
}

func TestPprofServer_NonLoopbackFailsClosed(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, addr string
	}{
		{name: "ipv4_unspecified", addr: "0.0.0.0:6060"},
		{name: "ipv6_unspecified", addr: "[::]:6060"},
		{name: "empty_host", addr: ":6060"},
		{name: "testnet1_ip", addr: "192.0.2.1:6060"},
		{name: "testnet3_ip", addr: "203.0.113.10:6060"},
		{name: "empty", addr: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			srv, err := NewPprofServer(t.Context(), tt.addr, zap.NewNop())
			if err == nil {
				_ = srv.Shutdown(t.Context())
				t.Errorf("expected NewPprofServer(%q) to fail closed, got nil", tt.addr)
			}
		})
	}
}
