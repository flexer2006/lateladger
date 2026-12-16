package telemetry

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/metadata"
)

const (
	traceParentPrefix       = "00-"
	traceParentDash         = "-"
	traceParentInvalidVer   = "ff"
	traceParentSep          = '-'
	traceParentZeroByte     = '0'
	traceParentLen          = 55
	traceParentSep1Idx      = 2
	traceParentSep2Idx      = 35
	traceParentSep3Idx      = 52
	traceParentTraceIDStart = 3
	traceParentSpanIDStart  = 36
	traceParentFlagsStart   = 53
)

var (
	errMalformedTraceParent = errors.New("malformed traceparent format: expected 00-{32hex}-{16hex}-{2hex}")
	errInvalidTraceParent   = errors.New("invalid all-zero trace_id/span_id or invalid ff version in traceparent")
)

func isHexByte(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')
}

func isAllZeros(s string) bool {
	for i := range len(s) {
		if s[i] != traceParentZeroByte {
			return false
		}
	}
	return true
}

type MetadataCarrier metadata.MD

var _ propagation.TextMapCarrier = MetadataCarrier{}

func (m MetadataCarrier) Get(key string) string {
	vals := metadata.MD(m).Get(key)
	if len(vals) > 0 {
		return vals[0]
	}
	return ""
}

func (m MetadataCarrier) Set(key, val string) {
	metadata.MD(m).Set(key, val)
}

func (m MetadataCarrier) Keys() []string {
	return slices.Collect(maps.Keys(m))
}

func ExtractGRPCTraceContext(ctx context.Context) context.Context {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ctx
	}
	return otel.GetTextMapPropagator().Extract(ctx, MetadataCarrier(md))
}

func FormatTraceParent(sc trace.SpanContext) string {
	if !sc.IsValid() {
		return ""
	}
	return traceParentPrefix + sc.TraceID().String() + traceParentDash + sc.SpanID().String() + traceParentDash + sc.TraceFlags().String()
}

func ParseTraceParent(tp string) (version, traceID, spanID, flags string, err error) {
	tp = strings.TrimSpace(tp)
	if len(tp) != traceParentLen || tp[traceParentSep1Idx] != traceParentSep || tp[traceParentSep2Idx] != traceParentSep || tp[traceParentSep3Idx] != traceParentSep {
		return "", "", "", "", errMalformedTraceParent
	}

	for i := range len(tp) {
		if i == traceParentSep1Idx || i == traceParentSep2Idx || i == traceParentSep3Idx {
			continue
		}
		if !isHexByte(tp[i]) {
			return "", "", "", "", errMalformedTraceParent
		}
	}

	version = tp[0:traceParentSep1Idx]
	traceID = tp[traceParentTraceIDStart:traceParentSep2Idx]
	spanID = tp[traceParentSpanIDStart:traceParentSep3Idx]
	flags = tp[traceParentFlagsStart:traceParentLen]

	if version == traceParentInvalidVer || isAllZeros(traceID) || isAllZeros(spanID) {
		return "", "", "", "", errInvalidTraceParent
	}
	return version, traceID, spanID, flags, nil
}

func TraceParentFromContext(ctx context.Context) string {
	return FormatTraceParent(trace.SpanContextFromContext(ctx))
}
