package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.uber.org/zap"

	"github.com/flexer2006/lateledger/internal/telemetry"
)

type fakeLagAdminClient struct {
	fn     func(ctx context.Context, req kmsg.Request) (kmsg.Response, error)
	closed bool
}

func (f *fakeLagAdminClient) Request(ctx context.Context, req kmsg.Request) (kmsg.Response, error) {
	return f.fn(ctx, req)
}

func (f *fakeLagAdminClient) Close() {
	f.closed = true
}

func TestAdminConfig_Validate(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		mutate  func(*AdminConfig)
		name    string
		wantErr bool
	}{
		{
			name: "valid_default_with_brokers",
			mutate: func(c *AdminConfig) {
				c.Brokers = []string{"127.0.0.1:9092"}
				c.RequestTimeout = 0
			},
		},
		{
			name:    "empty_brokers",
			mutate:  func(c *AdminConfig) { c.Brokers = nil },
			wantErr: true,
		},
		{
			name: "empty_topic",
			mutate: func(c *AdminConfig) {
				c.Brokers = []string{"127.0.0.1:9092"}
				c.Topic = ""
			},
			wantErr: true,
		},
		{
			name: "empty_group",
			mutate: func(c *AdminConfig) {
				c.Brokers = []string{"127.0.0.1:9092"}
				c.ConsumerGroup = ""
			},
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := DefaultAdminConfig()
			tc.mutate(&cfg)
			err := cfg.Validate()
			if (err != nil) != tc.wantErr {
				t.Fatalf("Validate() error = %v, wantErr = %v", err, tc.wantErr)
			}
			if !tc.wantErr && cfg.RequestTimeout != DefaultRequestTimeout {
				t.Fatalf("expected RequestTimeout %v, got %v", DefaultRequestTimeout, cfg.RequestTimeout)
			}
		})
	}
}

func TestAdminLagChecker_LifecycleAndNilGuards(t *testing.T) {
	t.Parallel()

	if _, err := NewAdminLagChecker(AdminConfig{}, nil); err == nil {
		t.Fatal("expected error for invalid admin config")
	}

	cfg := DefaultAdminConfig()
	cfg.Brokers = []string{"127.0.0.1:9092"}
	checker, err := NewAdminLagChecker(cfg, nil)
	if err != nil {
		t.Fatalf("NewAdminLagChecker failed: %v", err)
	}
	if closeErr := checker.Close(); closeErr != nil {
		t.Fatalf("Close failed: %v", closeErr)
	}

	nilChecker := NewAdminLagCheckerWithClient(nil, synthTopicName, synthGroupID, zap.NewNop())
	if _, lagErr := nilChecker.GetConsumerLag(t.Context()); !errors.Is(lagErr, errNilAdminClient) {
		t.Fatalf("expected errNilAdminClient, got %v", lagErr)
	}

	rawClient, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:9092"))
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	defer rawClient.Close()
	wrapped := NewAdminLagCheckerWithClient(rawClient, synthTopicName, synthGroupID, nil)
	if closeErr := wrapped.Close(); closeErr != nil {
		t.Fatalf("Close wrapped non-owned client failed: %v", closeErr)
	}
}

func TestAdminLagChecker_GetConsumerLag(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		fn      func(context.Context, kmsg.Request) (kmsg.Response, error)
		name    string
		wantLag int64
		wantErr bool
	}{
		{
			name:    "positive_lag_groups_v8_response",
			wantLag: 15,
			fn: func(_ context.Context, req kmsg.Request) (kmsg.Response, error) {
				switch r := req.(type) {
				case *kmsg.MetadataRequest:
					resp := kmsg.NewPtrMetadataResponse()
					tResp := kmsg.NewMetadataResponseTopic()
					tResp.Topic = new(synthTopicName)
					for _, pid := range [...]int32{0, 1} {
						p := kmsg.NewMetadataResponseTopicPartition()
						p.Partition = pid
						tResp.Partitions = append(tResp.Partitions, p)
					}
					resp.Topics = []kmsg.MetadataResponseTopic{tResp}
					return resp, nil
				case *kmsg.ListOffsetsRequest:
					resp := kmsg.NewPtrListOffsetsResponse()
					tResp := kmsg.NewListOffsetsResponseTopic()
					tResp.Topic = synthTopicName
					p0 := kmsg.NewListOffsetsResponseTopicPartition()
					p0.Partition = 0
					p0.Offset = 100
					p1 := kmsg.NewListOffsetsResponseTopicPartition()
					p1.Partition = 1
					p1.Offset = 5
					tResp.Partitions = []kmsg.ListOffsetsResponseTopicPartition{p0, p1}
					resp.Topics = []kmsg.ListOffsetsResponseTopic{tResp}
					return resp, nil
				case *kmsg.OffsetFetchRequest:
					resp := kmsg.NewPtrOffsetFetchResponse()
					gResp := kmsg.NewOffsetFetchResponseGroup()
					gResp.Group = r.Group
					tResp := kmsg.NewOffsetFetchResponseGroupTopic()
					tResp.Topic = synthTopicName
					p0 := kmsg.NewOffsetFetchResponseGroupTopicPartition()
					p0.Partition = 0
					p0.Offset = 90
					p1 := kmsg.NewOffsetFetchResponseGroupTopicPartition()
					p1.Partition = 1
					p1.Offset = -1
					tResp.Partitions = []kmsg.OffsetFetchResponseGroupTopicPartition{p0, p1}
					gResp.Topics = []kmsg.OffsetFetchResponseGroupTopic{tResp}
					resp.Groups = []kmsg.OffsetFetchResponseGroup{gResp}
					return resp, nil
				default:
					return nil, errors.New("unexpected request")
				}
			},
		},
		{
			name:    "zero_lag_legacy_topics_response",
			wantLag: 0,
			fn: func(_ context.Context, req kmsg.Request) (kmsg.Response, error) {
				switch req.(type) {
				case *kmsg.MetadataRequest:
					resp := kmsg.NewPtrMetadataResponse()
					tResp := kmsg.NewMetadataResponseTopic()
					tResp.Topic = new(synthTopicName)
					p := kmsg.NewMetadataResponseTopicPartition()
					p.Partition = 0
					tResp.Partitions = []kmsg.MetadataResponseTopicPartition{p}
					resp.Topics = []kmsg.MetadataResponseTopic{tResp}
					return resp, nil
				case *kmsg.ListOffsetsRequest:
					resp := kmsg.NewPtrListOffsetsResponse()
					tResp := kmsg.NewListOffsetsResponseTopic()
					tResp.Topic = synthTopicName
					p := kmsg.NewListOffsetsResponseTopicPartition()
					p.Partition = 0
					p.Offset = 42
					tResp.Partitions = []kmsg.ListOffsetsResponseTopicPartition{p}
					resp.Topics = []kmsg.ListOffsetsResponseTopic{tResp}
					return resp, nil
				case *kmsg.OffsetFetchRequest:
					resp := kmsg.NewPtrOffsetFetchResponse()
					tResp := kmsg.NewOffsetFetchResponseTopic()
					tResp.Topic = synthTopicName
					p := kmsg.NewOffsetFetchResponseTopicPartition()
					p.Partition = 0
					p.Offset = 42
					tResp.Partitions = []kmsg.OffsetFetchResponseTopicPartition{p}
					resp.Topics = []kmsg.OffsetFetchResponseTopic{tResp}
					return resp, nil
				default:
					return nil, errors.New("unexpected request")
				}
			},
		},
		{
			name:    "metadata_topic_error_propagates",
			wantErr: true,
			fn: func(_ context.Context, req kmsg.Request) (kmsg.Response, error) {
				if _, ok := req.(*kmsg.MetadataRequest); ok {
					resp := kmsg.NewPtrMetadataResponse()
					tResp := kmsg.NewMetadataResponseTopic()
					tResp.Topic = new(synthTopicName)
					tResp.ErrorCode = 3
					resp.Topics = []kmsg.MetadataResponseTopic{tResp}
					return resp, nil
				}
				return nil, errors.New("unexpected")
			},
		},
		{
			name:    "offset_fetch_error_propagates",
			wantErr: true,
			fn: func(_ context.Context, req kmsg.Request) (kmsg.Response, error) {
				switch req.(type) {
				case *kmsg.MetadataRequest:
					resp := kmsg.NewPtrMetadataResponse()
					tResp := kmsg.NewMetadataResponseTopic()
					tResp.Topic = new(synthTopicName)
					tResp.Partitions = []kmsg.MetadataResponseTopicPartition{{Partition: 0}}
					resp.Topics = []kmsg.MetadataResponseTopic{tResp}
					return resp, nil
				case *kmsg.ListOffsetsRequest:
					resp := kmsg.NewPtrListOffsetsResponse()
					tResp := kmsg.NewListOffsetsResponseTopic()
					tResp.Topic = synthTopicName
					tResp.Partitions = []kmsg.ListOffsetsResponseTopicPartition{{Partition: 0, Offset: 10}}
					resp.Topics = []kmsg.ListOffsetsResponseTopic{tResp}
					return resp, nil
				case *kmsg.OffsetFetchRequest:
					return nil, errors.New("coordinator unreachable")
				default:
					return nil, errors.New("unexpected")
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client := new(fakeLagAdminClient{fn: tc.fn})
			checker := newAdminLagCheckerWithRequester(client, synthTopicName, synthGroupID, time.Second, nil)
			reg := prometheus.NewRegistry()
			checker.SetMetrics(telemetry.NewMetrics(reg))

			lag, err := checker.GetConsumerLag(t.Context())
			if (err != nil) != tc.wantErr {
				t.Fatalf("GetConsumerLag() error = %v, wantErr = %v", err, tc.wantErr)
			}
			if !tc.wantErr && lag != tc.wantLag {
				t.Fatalf("GetConsumerLag() = %d, want %d", lag, tc.wantLag)
			}
		})
	}
}
