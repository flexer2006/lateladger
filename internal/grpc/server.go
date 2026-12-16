package grpcservice

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"

	ingestv1 "github.com/flexer2006/lateledger/api/proto/lateledger/ingest/v1"
	"github.com/flexer2006/lateledger/internal/netutil"
)

const (
	DefaultMaxConnectionIdle     = 15 * time.Minute
	DefaultMaxConnectionAge      = 30 * time.Minute
	DefaultMaxConnectionAgeGrace = 5 * time.Minute
	DefaultKeepaliveTime         = 5 * time.Minute
	DefaultKeepaliveTimeout      = 20 * time.Second
	DefaultKeepaliveMinTime      = 5 * time.Second
	DefaultPermitWithoutStream   = true
	DefaultInitialWindowSize     = int32(1 << 20)
	DefaultInitialConnWindowSize = int32(4 << 20)
	DefaultMaxConcurrentStreams  = uint32(1000)
	DefaultMaxRecvMsgSize        = 4 << 20
	DefaultMaxSendMsgSize        = 4 << 20
	DefaultTCPKeepAlivePeriod    = netutil.DefaultTCPKeepAlivePeriod

	networkTCP   = "tcp"
	localhostStr = "localhost"
)

var (
	ingestServiceName = ingestv1.IngestService_ServiceDesc.ServiceName
	closerServiceName = ingestv1.CloserService_ServiceDesc.ServiceName
	quotaServiceName  = ingestv1.QuotaService_ServiceDesc.ServiceName
	queryServiceName  = ingestv1.QueryService_ServiceDesc.ServiceName

	errTLSRequired          = errors.New("grpc TLS credentials required unless insecure_dev_plaintext is set on loopback")
	errConflictingTLSMode   = errors.New("insecure_dev_plaintext cannot be combined with TLS certificate or mTLS settings")
	errInsecureNonLoopback  = errors.New("insecure_dev_plaintext is permitted only on loopback addresses")
	errMissingCertOrKey     = errors.New("both tls cert_file and key_file are required")
	errMissingClientCA      = errors.New("tls client_ca_file is required when require_client_cert is enabled")
	errInvalidClientCA      = errors.New("failed to parse tls client_ca_file PEM certificates")
	errMissingAuthenticator = errors.New("grpc authenticator is required when TLS is enabled")
)

type TLSConfig struct {
	CertFile, KeyFile, ClientCAFile         string
	RequireClientCert, InsecureDevPlaintext bool
}

type ServerConfig struct {
	Authenticator                                                                                                                     Authenticator
	Closer                                                                                                                            ingestv1.CloserServiceServer
	Quota                                                                                                                             ingestv1.QuotaServiceServer
	Query                                                                                                                             ingestv1.QueryServiceServer
	Logger                                                                                                                            *zap.Logger
	ListenAddr                                                                                                                        string
	TLS                                                                                                                               TLSConfig
	MaxConnectionIdle, MaxConnectionAge, MaxConnectionAgeGrace, KeepaliveTime, KeepaliveTimeout, KeepaliveMinTime, TCPKeepAlivePeriod time.Duration
	MaxRecvMsgSize, MaxSendMsgSize                                                                                                    int
	InitialWindowSize, InitialConnWindowSize                                                                                          int32
	MaxConcurrentStreams                                                                                                              uint32
	PermitWithoutStream, ReflectionEnabled                                                                                            bool
}

func DefaultServerConfig() ServerConfig {
	return ServerConfig{
		MaxConnectionIdle:     DefaultMaxConnectionIdle,
		MaxConnectionAge:      DefaultMaxConnectionAge,
		MaxConnectionAgeGrace: DefaultMaxConnectionAgeGrace,
		KeepaliveTime:         DefaultKeepaliveTime,
		KeepaliveTimeout:      DefaultKeepaliveTimeout,
		KeepaliveMinTime:      DefaultKeepaliveMinTime,
		TCPKeepAlivePeriod:    DefaultTCPKeepAlivePeriod,
		MaxRecvMsgSize:        DefaultMaxRecvMsgSize,
		MaxSendMsgSize:        DefaultMaxSendMsgSize,
		InitialWindowSize:     DefaultInitialWindowSize,
		InitialConnWindowSize: DefaultInitialConnWindowSize,
		MaxConcurrentStreams:  DefaultMaxConcurrentStreams,
		PermitWithoutStream:   DefaultPermitWithoutStream,
	}
}

func isLoopbackAddr(addr string) bool {
	trimmed := strings.TrimSpace(addr)
	if trimmed == "" {
		return false
	}
	host := trimmed
	if splitHost, _, err := net.SplitHostPort(trimmed); err == nil {
		host = splitHost
	}
	host = strings.TrimPrefix(strings.TrimSuffix(host, "]"), "[")
	if host == "" {
		return false
	}
	if strings.EqualFold(host, localhostStr) {
		return true
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	return ip.IsLoopback()
}

func buildTLSServerOption(cfg ServerConfig) (grpc.ServerOption, error) {
	t := cfg.TLS
	hasTLSFiles := t.CertFile != "" || t.KeyFile != "" || t.ClientCAFile != "" || t.RequireClientCert
	if t.InsecureDevPlaintext {
		if hasTLSFiles {
			return nil, errConflictingTLSMode
		}
		if cfg.ListenAddr != "" && !isLoopbackAddr(cfg.ListenAddr) {
			return nil, fmt.Errorf("%w: %q", errInsecureNonLoopback, cfg.ListenAddr)
		}
		return nil, nil
	}

	if t.CertFile == "" || t.KeyFile == "" {
		if !hasTLSFiles {
			return nil, errTLSRequired
		}
		return nil, errMissingCertOrKey
	}

	if cfg.Authenticator == nil {
		return nil, errMissingAuthenticator
	}

	cert, err := tls.LoadX509KeyPair(filepath.Clean(t.CertFile), filepath.Clean(t.KeyFile))
	if err != nil {
		return nil, fmt.Errorf("failed to load grpc TLS keypair: %w", err)
	}

	tlsCfg := new(tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
	})

	if t.RequireClientCert || t.ClientCAFile != "" {
		if t.ClientCAFile == "" {
			return nil, errMissingClientCA
		}
		cleanCA := filepath.Clean(t.ClientCAFile)
		caRoot, rootErr := os.OpenRoot(filepath.Dir(cleanCA))
		if rootErr != nil {
			return nil, fmt.Errorf("failed to read grpc client CA file: %w", rootErr)
		}
		caPEM, readErr := caRoot.ReadFile(filepath.Base(cleanCA))
		closeErr := caRoot.Close()
		if readErr != nil {
			return nil, fmt.Errorf("failed to read grpc client CA file: %w", readErr)
		}
		if closeErr != nil {
			return nil, fmt.Errorf("failed to close grpc client CA root: %w", closeErr)
		}
		caPool := x509.NewCertPool()
		if !caPool.AppendCertsFromPEM(caPEM) {
			return nil, errInvalidClientCA
		}
		tlsCfg.ClientCAs = caPool
		tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
	}

	return grpc.Creds(credentials.NewTLS(tlsCfg)), nil
}

func baseServerOptions(cfg ServerConfig) []grpc.ServerOption {
	for _, d := range [...]struct {
		dst      *time.Duration
		fallback time.Duration
	}{
		{dst: &cfg.MaxConnectionIdle, fallback: DefaultMaxConnectionIdle},
		{dst: &cfg.MaxConnectionAge, fallback: DefaultMaxConnectionAge},
		{dst: &cfg.MaxConnectionAgeGrace, fallback: DefaultMaxConnectionAgeGrace},
		{dst: &cfg.KeepaliveTime, fallback: DefaultKeepaliveTime},
		{dst: &cfg.KeepaliveTimeout, fallback: DefaultKeepaliveTimeout},
		{dst: &cfg.KeepaliveMinTime, fallback: DefaultKeepaliveMinTime},
	} {
		if *d.dst <= 0 {
			*d.dst = d.fallback
		}
	}
	for _, d := range [...]struct {
		dst      *int32
		fallback int32
	}{
		{dst: &cfg.InitialWindowSize, fallback: DefaultInitialWindowSize},
		{dst: &cfg.InitialConnWindowSize, fallback: DefaultInitialConnWindowSize},
	} {
		if *d.dst <= 0 {
			*d.dst = d.fallback
		}
	}
	for _, d := range [...]struct {
		dst      *int
		fallback int
	}{
		{dst: &cfg.MaxRecvMsgSize, fallback: DefaultMaxRecvMsgSize},
		{dst: &cfg.MaxSendMsgSize, fallback: DefaultMaxSendMsgSize},
	} {
		if *d.dst <= 0 {
			*d.dst = d.fallback
		}
	}
	if cfg.MaxConcurrentStreams == 0 {
		cfg.MaxConcurrentStreams = DefaultMaxConcurrentStreams
	}

	return []grpc.ServerOption{
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionIdle:     cfg.MaxConnectionIdle,
			MaxConnectionAge:      cfg.MaxConnectionAge,
			MaxConnectionAgeGrace: cfg.MaxConnectionAgeGrace,
			Time:                  cfg.KeepaliveTime,
			Timeout:               cfg.KeepaliveTimeout,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             cfg.KeepaliveMinTime,
			PermitWithoutStream: cfg.PermitWithoutStream,
		}),
		grpc.InitialWindowSize(cfg.InitialWindowSize),
		grpc.InitialConnWindowSize(cfg.InitialConnWindowSize),
		grpc.MaxConcurrentStreams(cfg.MaxConcurrentStreams),
		grpc.MaxRecvMsgSize(cfg.MaxRecvMsgSize),
		grpc.MaxSendMsgSize(cfg.MaxSendMsgSize),
		grpc.WaitForHandlers(true),
	}
}

func ServerOptionsFromConfig(cfg ServerConfig) ([]grpc.ServerOption, error) {
	tlsOpt, err := buildTLSServerOption(cfg)
	if err != nil {
		return nil, err
	}
	opts := baseServerOptions(cfg)
	if tlsOpt != nil {
		opts = append(opts, tlsOpt)
	}
	unaryInterceptors := []grpc.UnaryServerInterceptor{RecoveryUnaryServerInterceptor(cfg.Logger)}
	streamInterceptors := []grpc.StreamServerInterceptor{RecoveryStreamServerInterceptor(cfg.Logger)}
	if cfg.Authenticator != nil {
		unaryInterceptors = append(unaryInterceptors, UnaryServerInterceptor(cfg.Authenticator))
		streamInterceptors = append(streamInterceptors, StreamServerInterceptor(cfg.Authenticator))
	}
	opts = append(opts,
		grpc.ChainUnaryInterceptor(unaryInterceptors...),
		grpc.ChainStreamInterceptor(streamInterceptors...),
	)
	return opts, nil
}

type Server struct {
	listener   net.Listener
	grpcServer *grpc.Server
	healthSrv  *health.Server
	logger     *zap.Logger
}

func NewServerWithConfig(
	ctx context.Context,
	addr string,
	handler ingestv1.IngestServiceServer,
	logger *zap.Logger,
	cfg ServerConfig,
	extraOpts ...grpc.ServerOption,
) (*Server, error) {
	if logger == nil {
		logger = zap.NewNop()
	}
	if cfg.Logger == nil {
		cfg.Logger = logger
	}
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = addr
	}

	//nolint:contextcheck // ServerOptionsFromConfig builds gRPC server options synchronously without a request context.
	baseOpts, err := ServerOptionsFromConfig(cfg)
	if err != nil {
		return nil, err
	}

	keepAlive := cfg.TCPKeepAlivePeriod
	if keepAlive <= 0 {
		keepAlive = DefaultTCPKeepAlivePeriod
	}

	lis, err := netutil.TCPListenConfig(keepAlive).Listen(ctx, networkTCP, addr)
	if err != nil {
		return nil, fmt.Errorf("failed to listen on %s: %w", addr, err)
	}

	allOpts := slices.Concat(baseOpts, extraOpts)
	grpcServer := grpc.NewServer(allOpts...)

	ingestv1.RegisterIngestServiceServer(grpcServer, handler)

	healthSrv := health.NewServer()
	healthSrv.SetServingStatus(ingestServiceName, healthpb.HealthCheckResponse_SERVING)
	if cfg.Closer != nil {
		ingestv1.RegisterCloserServiceServer(grpcServer, cfg.Closer)
		healthSrv.SetServingStatus(closerServiceName, healthpb.HealthCheckResponse_SERVING)
	}
	if cfg.Quota != nil {
		ingestv1.RegisterQuotaServiceServer(grpcServer, cfg.Quota)
		healthSrv.SetServingStatus(quotaServiceName, healthpb.HealthCheckResponse_SERVING)
	}
	if cfg.Query != nil {
		ingestv1.RegisterQueryServiceServer(grpcServer, cfg.Query)
		healthSrv.SetServingStatus(queryServiceName, healthpb.HealthCheckResponse_SERVING)
	}
	healthpb.RegisterHealthServer(grpcServer, healthSrv)

	if cfg.ReflectionEnabled {
		reflection.Register(grpcServer)
	}

	return new(Server{
		listener:   lis,
		grpcServer: grpcServer,
		healthSrv:  healthSrv,
		logger:     logger,
	}), nil
}

func (s *Server) Serve() error {
	s.logger.Info("gRPC server listening", zap.String("addr", s.listener.Addr().String()))
	return s.grpcServer.Serve(s.listener)
}

func (s *Server) GracefulStop() {
	if s.healthSrv != nil {
		s.healthSrv.Shutdown()
	}
	s.grpcServer.GracefulStop()
	if s.listener != nil {
		_ = s.listener.Close()
	}
}

func (s *Server) Stop() {
	if s.healthSrv != nil {
		s.healthSrv.Shutdown()
	}
	s.grpcServer.Stop()
	if s.listener != nil {
		_ = s.listener.Close()
	}
}

func (s *Server) Addr() string {
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return ""
}
