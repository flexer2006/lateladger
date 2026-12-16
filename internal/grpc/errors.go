package grpcservice

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/flexer2006/lateledger/internal/domain"
)

const (
	errMsgDeadlineExceeded = "request deadline exceeded"
	errMsgCanceled         = "request canceled"
	errMsgInternal         = "internal server error"
)

func ToGRPCStatus(err error) error {
	if err == nil {
		return nil
	}
	if dErr, ok := errors.AsType[*domain.Error](err); ok && dErr != nil {
		switch dErr.Code {
		case domain.CodeQuotaExceeded:
			return status.Error(codes.ResourceExhausted, dErr.Message)
		case domain.CodeValidation, domain.CodeClockSkew:
			return status.Error(codes.InvalidArgument, dErr.Message)
		case domain.CodeNotFound:
			return status.Error(codes.NotFound, dErr.Message)
		case domain.CodeWindowClosed, domain.CodeAccountInactive:
			return status.Error(codes.FailedPrecondition, dErr.Message)
		case domain.CodeUnavailable:
			return status.Error(codes.Unavailable, dErr.Message)
		case domain.CodeUnauthorizedTenant:
			return status.Error(codes.PermissionDenied, dErr.Message)
		case domain.CodeTimeout:
			return status.Error(codes.DeadlineExceeded, dErr.Message)
		case domain.CodeCanceled:
			return status.Error(codes.Canceled, dErr.Message)
		case domain.CodeDuplicateEvent:
			return status.Error(codes.AlreadyExists, dErr.Message)
		case domain.CodeSerializationFailed:
			return status.Error(codes.Aborted, dErr.Message)
		case domain.CodeInternal:
			fallthrough
		default:
			return status.Error(codes.Internal, dErr.Message)
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, errMsgDeadlineExceeded)
	}
	if errors.Is(err, context.Canceled) {
		return status.Error(codes.Canceled, errMsgCanceled)
	}
	return status.Error(codes.Internal, errMsgInternal)
}
