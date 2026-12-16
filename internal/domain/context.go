package domain

import (
	"context"
	"strings"
)

type idempotencyKeyContextKey struct{}

func WithIdempotencyKey(ctx context.Context, key string) context.Context {
	trimmed := strings.TrimSpace(key)
	if trimmed == "" {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, idempotencyKeyContextKey{}, trimmed)
}

func IdempotencyKeyFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	if key, ok := ctx.Value(idempotencyKeyContextKey{}).(string); ok && key != "" {
		return key, true
	}
	return "", false
}
