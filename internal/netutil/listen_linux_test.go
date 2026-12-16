//go:build linux

package netutil

import (
	"errors"
	"math"
	"net"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"
	"golang.org/x/sys/unix"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestTCPListenConfig_SocketOptions(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		cfg  *net.ListenConfig
		name string
		want TCPOptions
	}{
		{
			name: "defaults_when_zero_period",
			cfg:  TCPListenConfig(0),
			want: DefaultTCPOptions(),
		},
		{
			name: "defaults_when_negative_period",
			cfg:  TCPListenConfig(-5 * time.Second),
			want: TCPOptions{},
		},
		{
			name: "sub_second_clamps_to_one_second",
			cfg:  TCPListenConfig(250 * time.Millisecond),
			want: TCPOptions{KeepIdle: time.Second},
		},
		{
			name: "custom_tcp_options",
			cfg: ListenConfig(TCPOptions{
				KeepIdle:    45 * time.Second,
				KeepIntvl:   10 * time.Second,
				KeepCnt:     6,
				UserTimeout: 12 * time.Second,
			}),
			want: TCPOptions{
				KeepIdle:    45 * time.Second,
				KeepIntvl:   10 * time.Second,
				KeepCnt:     6,
				UserTimeout: 12 * time.Second,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			lis, err := tc.cfg.Listen(t.Context(), "tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("Listen failed: %v", err)
			}
			t.Cleanup(func() { _ = lis.Close() })

			if verifyErr := VerifyListenerOptions(lis, tc.want); verifyErr != nil {
				t.Errorf("VerifyListenerOptions failed: %v", verifyErr)
			}
		})
	}
}

func TestVerifyListenerOptions_Mismatch(t *testing.T) {
	t.Parallel()

	lis, err := TCPListenConfig(0).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	t.Cleanup(func() { _ = lis.Close() })

	mismatch := DefaultTCPOptions()
	mismatch.KeepIdle = 42 * time.Second
	if verifyErr := VerifyListenerOptions(lis, mismatch); verifyErr == nil {
		t.Fatal("expected mismatch error from VerifyListenerOptions, got nil")
	}
}

func TestApplySockOpts_Errors(t *testing.T) {
	t.Parallel()

	t.Run("fd_out_of_range", func(t *testing.T) {
		t.Parallel()
		err := applySockOpts(^uintptr(0), nil)
		if !errors.Is(err, errSocketDescriptorOutOfRange) {
			t.Fatalf("expected errSocketDescriptorOutOfRange, got %v", err)
		}
	})

	t.Run("invalid_fd_wraps_option_name", func(t *testing.T) {
		t.Parallel()
		opts := [...]sockOpt{
			{name: sockOptNameTCPKeepIdle, level: unix.IPPROTO_TCP, opt: unix.TCP_KEEPIDLE, val: DefaultTCPKeepIdleSeconds},
		}
		err := applySockOpts(uintptr(math.MaxInt), opts[:])
		if err == nil {
			t.Fatal("expected error for invalid fd, got nil")
		}
		if !strings.Contains(err.Error(), "setsockopt TCP_KEEPIDLE:") {
			t.Errorf("expected wrapped option name context, got: %v", err)
		}
		if !errors.Is(err, unix.EBADF) {
			t.Errorf("expected wrapped unix.EBADF, got: %v", err)
		}
	})
}
