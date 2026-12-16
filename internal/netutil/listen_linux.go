//go:build linux

package netutil

import (
	"errors"
	"fmt"
	"math"
	"net"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	DefaultTCPKeepAlivePeriod = 3 * time.Minute
	DefaultTCPKeepIntvl       = 15 * time.Second
	DefaultTCPKeepCnt         = 4
	DefaultTCPUserTimeout     = 20 * time.Second
	DefaultTCPKeepIdleSeconds = 180

	minTCPKeepIdleSeconds  = 1
	minTCPKeepIntvlSeconds = 1
	minTCPUserTimeoutMs    = 1
	sockOptEnabled         = 1

	sockOptNameReuseAddr      = "SO_REUSEADDR"
	sockOptNameKeepAlive      = "SO_KEEPALIVE"
	sockOptNameTCPNoDelay     = "TCP_NODELAY"
	sockOptNameTCPKeepIdle    = "TCP_KEEPIDLE"
	sockOptNameTCPKeepIntvl   = "TCP_KEEPINTVL"
	sockOptNameTCPKeepCnt     = "TCP_KEEPCNT"
	sockOptNameTCPUserTimeout = "TCP_USER_TIMEOUT"
)

var errSocketDescriptorOutOfRange = errors.New("socket descriptor out of range")

type TCPOptions struct {
	KeepIdle, KeepIntvl, UserTimeout time.Duration
	KeepCnt                          int
}

type sockOpt struct {
	name            string
	level, opt, val int
}

func DefaultTCPOptions() TCPOptions {
	return TCPOptions{
		KeepIdle:    DefaultTCPKeepAlivePeriod,
		KeepIntvl:   DefaultTCPKeepIntvl,
		UserTimeout: DefaultTCPUserTimeout,
		KeepCnt:     DefaultTCPKeepCnt,
	}
}

func normalizedSocketState(opts TCPOptions) TCPSocketState {
	defaults := DefaultTCPOptions()
	for _, d := range [...]struct {
		dst      *time.Duration
		fallback time.Duration
	}{
		{dst: &opts.KeepIdle, fallback: defaults.KeepIdle},
		{dst: &opts.KeepIntvl, fallback: defaults.KeepIntvl},
		{dst: &opts.UserTimeout, fallback: defaults.UserTimeout},
	} {
		if *d.dst <= 0 {
			*d.dst = d.fallback
		}
	}
	if opts.KeepCnt <= 0 {
		opts.KeepCnt = defaults.KeepCnt
	}

	return TCPSocketState{
		ReuseAddr:   sockOptEnabled,
		KeepAlive:   sockOptEnabled,
		NoDelay:     sockOptEnabled,
		KeepIdle:    max(int(opts.KeepIdle/time.Second), minTCPKeepIdleSeconds),
		KeepIntvl:   max(int(opts.KeepIntvl/time.Second), minTCPKeepIntvlSeconds),
		KeepCnt:     opts.KeepCnt,
		UserTimeout: max(int(opts.UserTimeout/time.Millisecond), minTCPUserTimeoutMs),
	}
}

func TCPListenConfig(keepAlivePeriod time.Duration) *net.ListenConfig {
	opts := DefaultTCPOptions()
	if keepAlivePeriod > 0 {
		opts.KeepIdle = keepAlivePeriod
	}
	return ListenConfig(opts)
}

func ListenConfig(opts TCPOptions) *net.ListenConfig {
	want := normalizedSocketState(opts)

	sockOpts := [...]sockOpt{
		{name: sockOptNameReuseAddr, level: unix.SOL_SOCKET, opt: unix.SO_REUSEADDR, val: want.ReuseAddr},
		{name: sockOptNameKeepAlive, level: unix.SOL_SOCKET, opt: unix.SO_KEEPALIVE, val: want.KeepAlive},
		{name: sockOptNameTCPNoDelay, level: unix.IPPROTO_TCP, opt: unix.TCP_NODELAY, val: want.NoDelay},
		{name: sockOptNameTCPKeepIdle, level: unix.IPPROTO_TCP, opt: unix.TCP_KEEPIDLE, val: want.KeepIdle},
		{name: sockOptNameTCPKeepIntvl, level: unix.IPPROTO_TCP, opt: unix.TCP_KEEPINTVL, val: want.KeepIntvl},
		{name: sockOptNameTCPKeepCnt, level: unix.IPPROTO_TCP, opt: unix.TCP_KEEPCNT, val: want.KeepCnt},
		{name: sockOptNameTCPUserTimeout, level: unix.IPPROTO_TCP, opt: unix.TCP_USER_TIMEOUT, val: want.UserTimeout},
	}

	return new(net.ListenConfig{
		Control: func(_, _ string, c syscall.RawConn) error {
			var sockErr error
			if err := c.Control(func(fd uintptr) {
				sockErr = applySockOpts(fd, sockOpts[:])
			}); err != nil {
				return err
			}
			return sockErr
		},
	})
}

func applySockOpts(fd uintptr, opts []sockOpt) error {
	if fd > math.MaxInt {
		return errSocketDescriptorOutOfRange
	}
	s := int(fd)
	for _, o := range opts {
		if err := unix.SetsockoptInt(s, o.level, o.opt, o.val); err != nil {
			return fmt.Errorf("setsockopt %s: %w", o.name, err)
		}
	}
	return nil
}

type TCPSocketState struct {
	ReuseAddr, KeepAlive, NoDelay, KeepIdle, KeepIntvl, KeepCnt, UserTimeout int
}

func inspectListener(lis net.Listener) (TCPSocketState, error) {
	tcpLis, ok := lis.(*net.TCPListener)
	if !ok {
		return TCPSocketState{}, fmt.Errorf("expected *net.TCPListener, got %T", lis)
	}
	rawConn, err := tcpLis.SyscallConn()
	if err != nil {
		return TCPSocketState{}, fmt.Errorf("syscall conn: %w", err)
	}

	var (
		state   TCPSocketState
		ctrlErr error
	)
	queries := [...]struct {
		dst        *int
		name       string
		level, opt int
	}{
		{dst: &state.ReuseAddr, name: sockOptNameReuseAddr, level: unix.SOL_SOCKET, opt: unix.SO_REUSEADDR},
		{dst: &state.KeepAlive, name: sockOptNameKeepAlive, level: unix.SOL_SOCKET, opt: unix.SO_KEEPALIVE},
		{dst: &state.NoDelay, name: sockOptNameTCPNoDelay, level: unix.IPPROTO_TCP, opt: unix.TCP_NODELAY},
		{dst: &state.KeepIdle, name: sockOptNameTCPKeepIdle, level: unix.IPPROTO_TCP, opt: unix.TCP_KEEPIDLE},
		{dst: &state.KeepIntvl, name: sockOptNameTCPKeepIntvl, level: unix.IPPROTO_TCP, opt: unix.TCP_KEEPINTVL},
		{dst: &state.KeepCnt, name: sockOptNameTCPKeepCnt, level: unix.IPPROTO_TCP, opt: unix.TCP_KEEPCNT},
		{dst: &state.UserTimeout, name: sockOptNameTCPUserTimeout, level: unix.IPPROTO_TCP, opt: unix.TCP_USER_TIMEOUT},
	}

	if controlErr := rawConn.Control(func(fd uintptr) {
		if fd > math.MaxInt {
			ctrlErr = errSocketDescriptorOutOfRange
			return
		}
		s := int(fd)
		for _, q := range queries {
			val, gErr := unix.GetsockoptInt(s, q.level, q.opt)
			if gErr != nil {
				ctrlErr = fmt.Errorf("getsockopt %s: %w", q.name, gErr)
				return
			}
			*q.dst = val
		}
	}); controlErr != nil {
		return TCPSocketState{}, fmt.Errorf("raw conn control: %w", controlErr)
	}
	if ctrlErr != nil {
		return TCPSocketState{}, ctrlErr
	}
	return state, nil
}

func VerifyListenerOptions(lis net.Listener, want TCPOptions) error {
	state, err := inspectListener(lis)
	if err != nil {
		return err
	}
	if state.ReuseAddr == 0 || state.KeepAlive == 0 || state.NoDelay == 0 {
		return fmt.Errorf("expected SO_REUSEADDR/SO_KEEPALIVE/TCP_NODELAY enabled, got %+v", state)
	}
	expected := normalizedSocketState(want)
	if state.KeepIdle != expected.KeepIdle ||
		state.KeepIntvl != expected.KeepIntvl ||
		state.KeepCnt != expected.KeepCnt ||
		state.UserTimeout != expected.UserTimeout {
		return fmt.Errorf("unexpected TCP options: got %+v, want idle=%d intvl=%d cnt=%d userTimeout=%d",
			state, expected.KeepIdle, expected.KeepIntvl, expected.KeepCnt, expected.UserTimeout)
	}
	return nil
}
