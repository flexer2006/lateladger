package telemetry

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/pprof"
	"net/netip"

	"go.uber.org/zap"

	"github.com/flexer2006/lateledger/internal/netutil"
)

const (
	maxTCPPort = math.MaxUint16

	pprofIndexPath   = "/debug/pprof/"
	pprofCmdlinePath = "/debug/pprof/cmdline"
	pprofProfilePath = "/debug/pprof/profile"
	pprofSymbolPath  = "/debug/pprof/symbol"
	pprofTracePath   = "/debug/pprof/trace"
)

func ValidateLoopbackAddr(addr string) error {
	ap, err := netip.ParseAddrPort(addr)
	if err != nil {
		return fmt.Errorf("invalid address format %q: %w", addr, err)
	}
	if ap.Port() == 0 {
		return fmt.Errorf("invalid port in %q: must be between 1 and %d", addr, maxTCPPort)
	}
	if !ap.Addr().IsLoopback() {
		return fmt.Errorf("pprof address %q is not a loopback IP (must be 127.0.0.1 or ::1)", addr)
	}
	return nil
}

type PprofServer struct {
	listener net.Listener
	server   *http.Server
	logger   *zap.Logger
}

func NewPprofServer(ctx context.Context, addr string, logger *zap.Logger) (*PprofServer, error) {
	if err := ValidateLoopbackAddr(addr); err != nil {
		return nil, fmt.Errorf("pprof security boundary violation: %w", err)
	}
	if logger == nil {
		logger = zap.NewNop()
	}

	lis, err := netutil.TCPListenConfig(netutil.DefaultTCPKeepAlivePeriod).Listen(ctx, networkTCP, addr)
	if err != nil {
		return nil, fmt.Errorf("failed to bind pprof listener on %s: %w", addr, err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc(pprofIndexPath, pprof.Index)
	mux.HandleFunc(pprofCmdlinePath, pprof.Cmdline)
	mux.HandleFunc(pprofProfilePath, pprof.Profile)
	mux.HandleFunc(pprofSymbolPath, pprof.Symbol)
	mux.HandleFunc(pprofTracePath, pprof.Trace)

	srv := new(http.Server{
		Handler:             mux,
		ReadHeaderTimeout:   defaultHTTPReadHeaderTimeout,
		ReadTimeout:         defaultHTTPReadTimeout,
		WriteTimeout:        defaultPprofWriteTimeout,
		IdleTimeout:         defaultHTTPIdleTimeout,
		MaxHeaderValueCount: http.DefaultMaxHeaderValueCount,
	})

	return new(PprofServer{
		listener: lis,
		server:   srv,
		logger:   logger,
	}), nil
}

func (p *PprofServer) Start() error {
	p.logger.Info("starting loopback pprof server", zap.String("addr", p.listener.Addr().String()))
	if err := p.server.Serve(p.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("pprof http serve error: %w", err)
	}
	return nil
}

func (p *PprofServer) Shutdown(ctx context.Context) error {
	shutdownErr := p.server.Shutdown(ctx)
	var closeErr error
	if p.listener != nil {
		if err := p.listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			closeErr = err
		}
	}
	return errors.Join(shutdownErr, closeErr)
}

func (p *PprofServer) Addr() string {
	if p.listener != nil {
		return p.listener.Addr().String()
	}
	return ""
}
