package kafka

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/postgres"
)

type fakeReplayPoller struct {
	onPoll func(call int) kgo.Fetches
	calls  atomic.Int32
	closed bool
}

func (f *fakeReplayPoller) PollRecords(_ context.Context, _ int) kgo.Fetches {
	return f.onPoll(int(f.calls.Add(1)))
}

func (f *fakeReplayPoller) Close() {
	f.closed = true
}

func newReplayAdminClient(topic string, partitions []int32, highWatermark int64) *fakeLagAdminClient {
	return new(fakeLagAdminClient{
		fn: func(_ context.Context, req kmsg.Request) (kmsg.Response, error) {
			switch r := req.(type) {
			case *kmsg.MetadataRequest:
				resp := kmsg.NewPtrMetadataResponse()
				tResp := kmsg.NewMetadataResponseTopic()
				tResp.Topic = new(topic)
				for _, pid := range partitions {
					tResp.Partitions = append(tResp.Partitions, kmsg.MetadataResponseTopicPartition{Partition: pid})
				}
				resp.Topics = []kmsg.MetadataResponseTopic{tResp}
				return resp, nil
			case *kmsg.ListOffsetsRequest:
				resp := kmsg.NewPtrListOffsetsResponse()
				tResp := kmsg.NewListOffsetsResponseTopic()
				tResp.Topic = topic
				for _, tp := range r.Topics {
					for _, p := range tp.Partitions {
						off := highWatermark
						if p.Timestamp > 0 {
							off = 0
						}
						tResp.Partitions = append(tResp.Partitions, kmsg.ListOffsetsResponseTopicPartition{
							Partition: p.Partition,
							Offset:    off,
						})
					}
				}
				resp.Topics = []kmsg.ListOffsetsResponseTopic{tResp}
				return resp, nil
			default:
				return nil, errors.New("unexpected admin request")
			}
		},
	})
}

func TestReplayRunner_ValidationAndNilGuards(t *testing.T) {
	t.Parallel()

	if _, err := NewReplayRunner(DefaultConsumerConfig(), nil, nil, nil); !errors.Is(err, errNilReplayStore) {
		t.Fatalf("expected errNilReplayStore, got %v", err)
	}

	badCfg := DefaultConsumerConfig()
	badCfg.Topic = ""
	if _, err := NewReplayRunner(badCfg, new(fakeInboxRepo), nil, nil); err == nil {
		t.Fatal("expected invalid consumer config error")
	}

	runner, err := NewReplayRunner(DefaultConsumerConfig(), new(fakeInboxRepo), nil, nil)
	if err != nil {
		t.Fatalf("NewReplayRunner failed: %v", err)
	}
	if _, runErr := runner.Run(t.Context(), ReplayOptions{FromOffset: 10, ToOffset: 5, HasToOff: true}); !errors.Is(runErr, errInvalidReplayRange) {
		t.Fatalf("expected errInvalidReplayRange, got %v", runErr)
	}
	if _, runErr := runner.Run(t.Context(), ReplayOptions{FromOffset: 0, ToOffset: -1}); !errors.Is(runErr, errInvalidReplayRange) {
		t.Fatalf("expected errInvalidReplayRange for negative ToOffset, got %v", runErr)
	}
	if _, runErr := runner.Run(t.Context(), ReplayOptions{
		FromTime: synthEpoch.Add(time.Hour),
		ToTime:   synthEpoch,
	}); !errors.Is(runErr, errInvalidReplayTimeWnd) {
		t.Fatalf("expected errInvalidReplayTimeWnd, got %v", runErr)
	}
}

func TestReplayRunner_Run_OffsetAndTimeRange_DryRun_40001Retry(t *testing.T) {
	t.Parallel()

	codec := NewJSONCodec()
	tenantID := uuid.New()
	ev1 := newTestUsageEvent(t, tenantID, "evt-replay-01", 150, "idem-replay-01")
	ev1.TargetWindowID = "win-closed-replay"
	ev2 := newTestUsageEvent(t, tenantID, "evt-replay-02", 250, "idem-replay-02")

	p1, err := codec.Encode(ev1)
	if err != nil {
		t.Fatalf("encode ev1: %v", err)
	}
	p2, err := codec.Encode(ev2)
	if err != nil {
		t.Fatalf("encode ev2: %v", err)
	}

	cases := [...]struct {
		name               string
		opts               ReplayOptions
		wantScanned        int64
		wantApplied        int64
		wantDups           int64
		wantLate           int64
		wantCorruptSkipped int64
		inject40001Once    bool
	}{
		{
			name:               "applies_valid_skips_corrupt_records_late_adjustment_after_40001",
			opts:               ReplayOptions{FromOffset: 0, ToOffset: 3, Partition: 0, HasPartition: true},
			inject40001Once:    true,
			wantScanned:        4,
			wantApplied:        2,
			wantDups:           1,
			wantLate:           1,
			wantCorruptSkipped: 1,
		},
		{
			name:               "dry_run_scans_without_mutating_store",
			opts:               ReplayOptions{FromTime: synthEpoch.Add(-time.Hour), ToTime: synthEpoch.Add(time.Hour), DryRun: true},
			wantScanned:        4,
			wantApplied:        0,
			wantCorruptSkipped: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			repo := new(fakeInboxRepo{
				windowsByID: map[string]*domain.BillingWindow{
					"win-closed-replay": new(domain.BillingWindow{
						TenantID: tenantID,
						WindowID: "win-closed-replay",
						MeterID:  synthMeterID,
						Status:   domain.WindowStateClosed,
					}),
				},
			})

			cfg := DefaultConsumerConfig()
			cfg.Topic = synthTopicName
			cfg.RetryBackoff = time.Millisecond
			cfg.MaxRetryBackoff = 2 * time.Millisecond

			runner, rErr := NewReplayRunner(cfg, repo, codec, nil)
			if rErr != nil {
				t.Fatalf("NewReplayRunner failed: %v", rErr)
			}
			runner.adminClient = newReplayAdminClient(synthTopicName, []int32{0}, 4)
			if tc.opts.DryRun {
				runner.adminClient = new(fakeLagAdminClient{
					fn: func(_ context.Context, req kmsg.Request) (kmsg.Response, error) {
						switch r := req.(type) {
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
							for _, tp := range r.Topics {
								for _, p := range tp.Partitions {
									off := int64(4)
									if p.Timestamp == tc.opts.FromTime.UTC().UnixMilli() {
										off = 0
									} else if p.Timestamp == tc.opts.ToTime.UTC().UnixMilli() {
										off = 3
									}
									tResp.Partitions = append(tResp.Partitions, kmsg.ListOffsetsResponseTopicPartition{
										Partition: p.Partition,
										Offset:    off,
									})
								}
							}
							resp.Topics = []kmsg.ListOffsetsResponseTopic{tResp}
							return resp, nil
						default:
							return nil, errors.New("unexpected admin request")
						}
					},
				})
			}

			var txCalls atomic.Int32
			runner.setTxBeginner(func(context.Context) (pgx.Tx, error) {
				if tc.inject40001Once && txCalls.Add(1) == 1 {
					tx, _ := newFakeTx(t, 1, -1, func() error {
						return new(pgconn.PgError{Code: postgres.SQLStateSerializationFailure, Message: "could not serialize"})
					})
					tx.rollbackFunc = func() error {
						repo.mu.Lock()
						clear(repo.seenIdempotency)
						repo.recordedEvents = nil
						repo.lateAdjustments = nil
						repo.mu.Unlock()
						return nil
					}
					return tx, nil
				}
				tx, _ := newFakeTx(t, 1, -1, nil)
				return tx, nil
			})

			poller := new(fakeReplayPoller{
				onPoll: func(call int) kgo.Fetches {
					if call > 1 {
						return nil
					}
					return buildSinglePartitionFetches(synthTopicName, 4, []*kgo.Record{
						new(kgo.Record{Topic: synthTopicName, Partition: 0, Offset: 0, Timestamp: synthEpoch, Value: p1}),
						new(kgo.Record{Topic: synthTopicName, Partition: 0, Offset: 1, Timestamp: synthEpoch, Value: p1}),
						new(kgo.Record{Topic: synthTopicName, Partition: 0, Offset: 2, Timestamp: synthEpoch, Value: []byte("{bad-json")}),
						new(kgo.Record{Topic: synthTopicName, Partition: 0, Offset: 3, Timestamp: synthEpoch, Value: p2}),
					})
				},
			})
			runner.newPoller = func([]string, string, map[int32]int64, string) (replayPollClient, error) {
				return poller, nil
			}

			res, runErr := runner.Run(t.Context(), tc.opts)
			if runErr != nil {
				t.Fatalf("ReplayRunner.Run failed: %v", runErr)
			}
			if res.RecordsScanned != tc.wantScanned {
				t.Fatalf("RecordsScanned = %d, want %d", res.RecordsScanned, tc.wantScanned)
			}
			if res.RecordsApplied != tc.wantApplied {
				t.Fatalf("RecordsApplied = %d, want %d", res.RecordsApplied, tc.wantApplied)
			}
			if res.DuplicatesSkipped != tc.wantDups {
				t.Fatalf("DuplicatesSkipped = %d, want %d", res.DuplicatesSkipped, tc.wantDups)
			}
			if res.LateAdjusted != tc.wantLate {
				t.Fatalf("LateAdjusted = %d, want %d", res.LateAdjusted, tc.wantLate)
			}
			if res.CorruptSkipped != tc.wantCorruptSkipped {
				t.Fatalf("CorruptSkipped = %d, want %d", res.CorruptSkipped, tc.wantCorruptSkipped)
			}
			if gotInboxes := len(repo.inboxes()); gotInboxes != 0 {
				t.Fatalf("replay must not mutate live kafka_consumer_inbox, got %d updates", gotInboxes)
			}
			if !poller.closed {
				t.Fatal("expected replay poller to be closed")
			}
		})
	}
}
