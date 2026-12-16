package kafka

import (
	"context"
	"slices"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

type RecordHeaderCarrier []kgo.RecordHeader

var _ propagation.TextMapCarrier = (*RecordHeaderCarrier)(nil)

func (c *RecordHeaderCarrier) Get(key string) string {
	idx := slices.IndexFunc(*c, func(h kgo.RecordHeader) bool {
		return strings.EqualFold(h.Key, key)
	})
	if idx >= 0 {
		return string((*c)[idx].Value)
	}
	return ""
}

func (c *RecordHeaderCarrier) Set(key, val string) {
	idx := slices.IndexFunc(*c, func(h kgo.RecordHeader) bool {
		return strings.EqualFold(h.Key, key)
	})
	if idx >= 0 {
		(*c)[idx].Value = []byte(val)
		return
	}
	*c = append(*c, kgo.RecordHeader{Key: key, Value: []byte(val)})
}

func (c *RecordHeaderCarrier) Keys() []string {
	keys := make([]string, 0, len(*c))
	for _, h := range *c {
		keys = append(keys, h.Key)
	}
	return keys
}

func InjectTraceContext(ctx context.Context, headers *[]kgo.RecordHeader) {
	carrier := (*RecordHeaderCarrier)(headers)
	otel.GetTextMapPropagator().Inject(ctx, carrier)
}

func ExtractTraceContext(ctx context.Context, headers []kgo.RecordHeader) context.Context {
	carrier := (*RecordHeaderCarrier)(&headers)
	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}
