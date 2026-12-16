package grpcservice

import (
	"context"
	"runtime/debug"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/flexer2006/lateledger/internal/telemetry"
)

const errMsgInternalPanic = "internal server error"

func recoverToStatus(ctx context.Context, logger *zap.Logger, method string, r any) error {
	if logger == nil {
		logger = zap.NewNop()
	}
	telemetry.LoggerWithContext(ctx, logger).Error("recovered from gRPC handler panic",
		zap.String("grpc_method", method),
		zap.Any("panic", r),
		zap.ByteString("stack", debug.Stack()),
	)
	return status.Error(codes.Internal, errMsgInternalPanic)
}

// RecoveryUnaryServerInterceptor isolates panics in unary gRPC handlers to codes.Internal.
func RecoveryUnaryServerInterceptor(logger *zap.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if r := recover(); r != nil {
				resp = nil
				err = recoverToStatus(ctx, logger, info.FullMethod, r)
			}
		}()
		return handler(ctx, req)
	}
}

// RecoveryStreamServerInterceptor isolates panics in streaming gRPC handlers to codes.Internal.
func RecoveryStreamServerInterceptor(logger *zap.Logger) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		defer func() {
			if r := recover(); r != nil {
				err = recoverToStatus(ss.Context(), logger, info.FullMethod, r)
			}
		}()
		return handler(srv, ss)
	}
}
