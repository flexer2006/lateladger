package kafka

import (
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"

	"github.com/flexer2006/lateledger/internal/domain"
)

type EventCodec interface {
	Encode(event *domain.UsageEvent) ([]byte, error)
	Decode(data []byte) (*domain.UsageEvent, error)
}

type JSONCodec struct{}

var _ EventCodec = (*JSONCodec)(nil)

func NewJSONCodec() *JSONCodec {
	return new(JSONCodec)
}

func (c *JSONCodec) Encode(event *domain.UsageEvent) ([]byte, error) {
	if event == nil {
		return nil, errors.New("cannot encode nil usage event")
	}
	data, err := jsonv2.Marshal(event)
	if err != nil {
		return nil, fmt.Errorf("failed to encode usage event: %w", err)
	}
	return data, nil
}

func (c *JSONCodec) Decode(data []byte) (*domain.UsageEvent, error) {
	if len(data) == 0 {
		return nil, errors.New("cannot decode empty usage event payload")
	}
	event := new(domain.UsageEvent)
	if err := jsonv2.Unmarshal(data, event); err != nil {
		return nil, fmt.Errorf("failed to decode usage event: %w", err)
	}
	return event, nil
}
