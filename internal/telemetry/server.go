package telemetry

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"

	"github.com/flexer2006/lateledger/internal/netutil"
)

const (
	networkTCP = "tcp"

	pathMetrics = "/metrics"
	pathHealthz = "/healthz"
	pathLivez   = "/livez"
	pathReadyz  = "/readyz"

	headerContentType        = "Content-Type"
	contentTypeJSON          = "application/json"
	statusOK                 = "ok"
	statusReady              = "ready"
	statusNotReady           = "not_ready"
	statusServiceUnavailable = "service unavailable"

	defaultHTTPReadHeaderTimeout = 2 * time.Second
	defaultHTTPReadTimeout       = 5 * time.Second
	defaultHTTPWriteTimeout      = 10 * time.Second
	defaultHTTPIdleTimeout       = 60 * time.Second
	defaultReadyzTimeout         = 3 * time.Second
	defaultPprofWriteTimeout     = 60 * time.Second
	defaultMetricsScrapeTimeout  = 8 * time.Second
	defaultMetricsMaxInFlight    = 8
)

type zapPromLogger struct {
	logger *zap.Logger
}

func (l zapPromLogger) Println(v ...any) {
	l.logger.Warn("prometheus metrics handler error", zap.String("detail", fmt.Sprint(v...)))
}

type healthResponse struct {
	Status string `json:"status"`
	Time   string `json:"time"`
}

type readyResponse struct {
	Failures map[string]string `json:"failures,omitempty"`
	Status   string            `json:"status"`
}

type HealthChecker interface {
	Name() string
	Check(ctx context.Context) error
}

type HealthCheckFunc struct {
	Func      func(ctx context.Context) error
	CheckName string
}

func (h HealthCheckFunc) Name() string { return h.CheckName }

func (h HealthCheckFunc) Check(ctx context.Context) error { return h.Func(ctx) }

type Server struct {
	listener   net.Listener
	httpServer *http.Server
	logger     *zap.Logger
	checkers   []HealthChecker
}

func NewServer(ctx context.Context, host string, port int, gatherer prometheus.Gatherer, checkers []HealthChecker, logger *zap.Logger) (*Server, error) {
	if logger == nil {
		logger = zap.NewNop()
	}
	if gatherer == nil {
		gatherer = prometheus.DefaultGatherer
	}

	addr := net.JoinHostPort(host, strconv.Itoa(port))
	lis, err := netutil.TCPListenConfig(netutil.DefaultTCPKeepAlivePeriod).Listen(ctx, networkTCP, addr)
	if err != nil {
		return nil, fmt.Errorf("failed to listen on %s: %w", addr, err)
	}

	mux := http.NewServeMux()
	s := new(Server{
		listener: lis,
		checkers: slices.Clone(checkers),
		logger:   logger,
	})

	mux.Handle(pathMetrics, promhttp.HandlerFor(gatherer, promhttp.HandlerOpts{
		EnableOpenMetrics:   true,
		MaxRequestsInFlight: defaultMetricsMaxInFlight,
		Timeout:             defaultMetricsScrapeTimeout,
		CoalesceGather:      true,
		ErrorLog:            zapPromLogger{logger: logger},
	}))

	mux.HandleFunc(pathHealthz, s.handleHealthz)
	mux.HandleFunc(pathLivez, s.handleHealthz)
	mux.HandleFunc(pathReadyz, s.handleReadyz)

	s.httpServer = new(http.Server{
		Handler:             mux,
		ReadHeaderTimeout:   defaultHTTPReadHeaderTimeout,
		ReadTimeout:         defaultHTTPReadTimeout,
		WriteTimeout:        defaultHTTPWriteTimeout,
		IdleTimeout:         defaultHTTPIdleTimeout,
		MaxHeaderValueCount: http.DefaultMaxHeaderValueCount,
	})

	return s, nil
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set(headerContentType, contentTypeJSON)
	w.WriteHeader(http.StatusOK)
	if err := jsonv2.MarshalWrite(w, new(healthResponse{
		Status: statusOK,
		Time:   time.Now().UTC().Format(time.RFC3339),
	})); err != nil {
		s.logger.Warn("failed encoding healthz response", zap.Error(err))
	}
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), defaultReadyzTimeout)
	defer cancel()

	var failures map[string]string
	for _, chk := range s.checkers {
		if err := chk.Check(ctx); err != nil {
			s.logger.Warn("readiness check failed", zap.String("checker", chk.Name()), zap.Error(err))
			if failures == nil {
				failures = make(map[string]string, len(s.checkers))
			}
			failures[chk.Name()] = statusServiceUnavailable
		}
	}

	w.Header().Set(headerContentType, contentTypeJSON)
	if len(failures) > 0 {
		w.WriteHeader(http.StatusServiceUnavailable)
		if err := jsonv2.MarshalWrite(w, new(readyResponse{
			Status:   statusNotReady,
			Failures: failures,
		})); err != nil {
			s.logger.Warn("failed encoding readyz response", zap.Error(err))
		}
		return
	}

	w.WriteHeader(http.StatusOK)
	if err := jsonv2.MarshalWrite(w, new(readyResponse{
		Status: statusReady,
	})); err != nil {
		s.logger.Warn("failed encoding readyz response", zap.Error(err))
	}
}

func (s *Server) Start() error {
	s.logger.Info("starting metrics and health server", zap.String("addr", s.listener.Addr().String()))
	if err := s.httpServer.Serve(s.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("telemetry http serve error: %w", err)
	}
	return nil
}

func (s *Server) Shutdown(ctx context.Context) error {
	shutdownErr := s.httpServer.Shutdown(ctx)
	var closeErr error
	if s.listener != nil {
		if err := s.listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			closeErr = err
		}
	}
	return errors.Join(shutdownErr, closeErr)
}

func (s *Server) Addr() string {
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return ""
}
