package kafka

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/postgres"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

func newTestConsumer(t *testing.T, client consumerClient, cfg ConsumerConfig, repo PoolProvider, proc *BatchProcessor) *FranzConsumer {
	t.Helper()
	return new(FranzConsumer{
		client:    client,
		processor: proc,
		cfg:       cfg,
		repo:      repo,
		logger:    zap.NewNop(),
		stopCh:    make(chan struct{}),
		doneCh:    make(chan struct{}),
	})
}

func buildSinglePartitionFetches(topic string, highWatermark int64, records []*kgo.Record) kgo.Fetches {
	return kgo.Fetches{
		{
			Topics: []kgo.FetchTopic{
				{
					Topic: topic,
					Partitions: []kgo.FetchPartition{
						{
							Partition:     0,
							HighWatermark: highWatermark,
							Records:       records,
						},
					},
				},
			},
		},
	}
}

func gatherGaugeValue(t *testing.T, reg *prometheus.Registry, name string) (float64, bool) {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, fam := range families {
		if fam.GetName() != name {
			continue
		}
		for _, m := range fam.GetMetric() {
			if g := m.GetGauge(); g != nil {
				return g.GetValue(), true
			}
		}
	}
	return 0, false
}

func TestNewConsumer_InvalidConfig(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		mutate func(*ConsumerConfig)
		name   string
	}{
		{
			name: "empty_topic",
			mutate: func(c *ConsumerConfig) {
				c.Topic = ""
			},
		},
		{
			name: "empty_brokers",
			mutate: func(c *ConsumerConfig) {
				c.Brokers = nil
			},
		},
		{
			name: "empty_consumer_group",
			mutate: func(c *ConsumerConfig) {
				c.ConsumerGroup = ""
			},
		},
		{
			name: "zero_batch_size",
			mutate: func(c *ConsumerConfig) {
				c.BatchSize = 0
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := DefaultConsumerConfig()
			tc.mutate(&cfg)

			if _, err := NewConsumer(cfg, nil, nil, nil); err == nil {
				t.Fatal("expected error for invalid consumer config, got nil")
			}
		})
	}
}

func TestNewConsumer_ValidDefaultConfig(t *testing.T) {
	t.Parallel()

	consumer, err := NewConsumer(DefaultConsumerConfig(), nil, nil, nil)
	if err != nil {
		t.Fatalf("NewConsumer(DefaultConsumerConfig()) failed: %v", err)
	}
	if closeErr := consumer.drainAndClose(); closeErr != nil {
		t.Fatalf("drainAndClose failed: %v", closeErr)
	}
}

func TestFranzConsumer_Stop(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		run  func(*testing.T)
		name string
	}{
		{
			name: "already_done_idempotent_stop",
			run: func(t *testing.T) {
				t.Helper()
				cfg := DefaultConsumerConfig()
				consumer := NewConsumerWithClient(nil, cfg, nil, nil, zap.NewNop())
				close(consumer.doneCh)

				if err := consumer.Stop(); err != nil {
					t.Fatalf("unexpected stop error: %v", err)
				}
				if err := consumer.Stop(); err != nil {
					t.Fatalf("unexpected second stop error: %v", err)
				}
			},
		},
		{
			name: "stop_unblocks_running_poll_and_drains",
			run: func(t *testing.T) {
				t.Helper()
				synctest.Test(t, func(t *testing.T) {
					cfg := DefaultConsumerConfig()
					fakeClient := new(fakeConsumerClient)
					consumer := newTestConsumer(t, fakeClient, cfg, nil, nil)

					startErrCh := make(chan error, 1)
					go func() {
						startErrCh <- consumer.Start(t.Context())
					}()

					synctest.Wait()

					if err := consumer.Stop(); err != nil {
						t.Fatalf("unexpected stop error: %v", err)
					}
					if err := <-startErrCh; err != nil {
						t.Fatalf("unexpected Start error: %v", err)
					}
					if err := consumer.Stop(); err != nil {
						t.Fatalf("unexpected second stop error: %v", err)
					}

					snap := fakeClient.snapshot()
					if !snap.closed {
						t.Fatal("expected underlying consumer client to be closed on Stop")
					}
				})
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.run(t)
		})
	}
}

func TestFranzConsumer_DrainAndClose_NeverCommitsFailedBatch(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name                    string
		recordPayload           []byte
		beginTxErr, commitTxErr bool
	}{
		{
			name:          "begin_tx_failure",
			beginTxErr:    true,
			recordPayload: []byte(`{}`),
		},
		{
			name:        "commit_tx_failure",
			commitTxErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				cfg := DefaultConsumerConfig()
				repo := new(fakeInboxRepo)
				codec := NewJSONCodec()
				proc := NewBatchProcessor(repo, codec, cfg.ConsumerGroup, cfg.Topic)
				proc.SetPartitionFencingToken(0, 1)

				payload := tc.recordPayload
				if payload == nil {
					var err error
					payload, err = codec.Encode(newTestUsageEvent(t, uuid.New(), "evt-synth-fail-001", 100, "idem-synth-fail-001"))
					if err != nil {
						t.Fatalf("encode failed: %v", err)
					}
				}

				if tc.beginTxErr {
					proc.setTxBeginner(func(context.Context) (pgx.Tx, error) {
						return nil, errors.New("simulated postgres connection failure before commit")
					})
				} else {
					tx, _ := newFakeTx(t, 1, -1, func() error {
						if tc.commitTxErr {
							return errors.New("simulated postgres commit failure")
						}
						return nil
					})
					proc.setTxBeginner(func(context.Context) (pgx.Tx, error) {
						return tx, nil
					})
				}

				ctx, cancel := context.WithCancel(t.Context())
				t.Cleanup(cancel)

				fakeClient := new(fakeConsumerClient{
					onPoll: func(call int) kgo.Fetches {
						if call == 1 {
							return buildSinglePartitionFetches(cfg.Topic, 100, []*kgo.Record{
								new(kgo.Record{Topic: cfg.Topic, Partition: 0, Offset: 42, Value: payload}),
							})
						}
						cancel()
						return nil
					},
				})

				reg := prometheus.NewRegistry()
				m := telemetry.NewMetrics(reg)
				consumer := newTestConsumer(t, fakeClient, cfg, repo, proc)
				consumer.SetMetrics(m)
				if startErr := consumer.Start(ctx); startErr != nil {
					t.Fatalf("unexpected error from consumer.Start: %v", startErr)
				}

				snap := fakeClient.snapshot()
				if len(snap.committedRecords) != 0 {
					t.Fatalf("INV-07 VIOLATION: expected 0 committed records on rolled-back batch, got %d", len(snap.committedRecords))
				}
				if !snap.closed {
					t.Fatal("expected underlying consumer client to be closed during drainAndClose")
				}
				if _, ok := gatherGaugeValue(t, reg, "lateledger_kafka_consumer_lag"); ok {
					t.Fatal("expected consumer lag gauge not to be recorded when batch fails")
				}
			})
		})
	}
}

func TestFranzConsumer_StartHandlesErrClientClosed(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		partitionError error
		name           string
		cancelOnPoll   bool
	}{
		{
			name:           "partition_err_client_closed",
			partitionError: kgo.ErrClientClosed,
		},
		{
			name:         "context_canceled_during_poll",
			cancelOnPoll: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				cfg := DefaultConsumerConfig()
				ctx, cancel := context.WithCancel(t.Context())
				t.Cleanup(cancel)

				fakeClient := new(fakeConsumerClient{
					onPoll: func(_ int) kgo.Fetches {
						if tc.cancelOnPoll {
							cancel()
							return nil
						}
						return kgo.Fetches{
							{
								Topics: []kgo.FetchTopic{
									{
										Topic: cfg.Topic,
										Partitions: []kgo.FetchPartition{
											{
												Partition: 0,
												Err:       tc.partitionError,
											},
										},
									},
								},
							},
						}
					},
				})

				consumer := newTestConsumer(t, fakeClient, cfg, nil, nil)
				if err := consumer.Start(ctx); err != nil {
					t.Fatalf("expected clean exit, got: %v", err)
				}

				snap := fakeClient.snapshot()
				if !snap.closed {
					t.Fatal("expected consumer client to be closed")
				}
				if snap.allowRebalCalls == 0 {
					t.Fatal("expected AllowRebalance to be called")
				}
			})
		})
	}
}

func TestFranzConsumer_PostDBCommit_CommitsOffsetWhenParentCtxCancels(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name          string
		commitTimeout time.Duration
	}{
		{
			name:          "explicit_commit_timeout",
			commitTimeout: 2 * time.Second,
		},
		{
			name:          "default_commit_timeout_fallback",
			commitTimeout: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				cfg := DefaultConsumerConfig()
				cfg.CommitTimeout = tc.commitTimeout
				repo := new(fakeInboxRepo)
				codec := NewJSONCodec()
				proc := NewBatchProcessor(repo, codec, cfg.ConsumerGroup, cfg.Topic)
				proc.SetPartitionFencingToken(0, 1)

				ctx, cancel := context.WithCancel(t.Context())
				t.Cleanup(cancel)

				tx, _ := newFakeTx(t, 1, -1, func() error {
					cancel()
					return nil
				})
				proc.setTxBeginner(func(context.Context) (pgx.Tx, error) {
					return tx, nil
				})

				payload, err := codec.Encode(newTestUsageEvent(t, uuid.New(), "evt-synth-commit-001", 100, "idem-synth-commit-001"))
				if err != nil {
					t.Fatalf("encode failed: %v", err)
				}

				fakeClient := new(fakeConsumerClient{
					onPoll: func(call int) kgo.Fetches {
						if call == 1 {
							return buildSinglePartitionFetches(cfg.Topic, 20, []*kgo.Record{
								new(kgo.Record{Topic: cfg.Topic, Partition: 0, Offset: 7, Value: payload}),
							})
						}
						return nil
					},
				})

				reg := prometheus.NewRegistry()
				m := telemetry.NewMetrics(reg)
				consumer := newTestConsumer(t, fakeClient, cfg, repo, proc)
				consumer.SetMetrics(m)
				if startErr := consumer.Start(ctx); startErr != nil {
					t.Fatalf("unexpected error from consumer.Start: %v", startErr)
				}

				snap := fakeClient.snapshot()
				if len(snap.committedRecords) != 1 || snap.committedRecords[0].Offset != 7 {
					t.Fatalf("expected committed offset 7 after DB commit, got %+v", snap.committedRecords)
				}
				if len(snap.commitCtxErrs) != 1 || snap.commitCtxErrs[0] != nil {
					t.Fatalf("expected non-canceled commitCtx on post-DB commit, got %v", snap.commitCtxErrs)
				}
				lag, ok := gatherGaugeValue(t, reg, "lateledger_kafka_consumer_lag")
				if !ok || lag != 12 {
					t.Fatalf("expected consumer lag 12 (20 - 8), got %v (present=%v)", lag, ok)
				}
			})
		})
	}
}

func TestFranzConsumer_HighWatermarkUpdatesLagMetric(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name                  string
		highWatermark, offset int64
		wantLag               float64
		wantRecorded          bool
	}{
		{
			name:          "positive_lag",
			highWatermark: 50,
			offset:        9,
			wantLag:       40,
			wantRecorded:  true,
		},
		{
			name:          "caught_up_zero_lag",
			highWatermark: 10,
			offset:        9,
			wantLag:       0,
			wantRecorded:  true,
		},
		{
			name:          "watermark_behind_clamped_to_zero",
			highWatermark: 5,
			offset:        9,
			wantLag:       0,
			wantRecorded:  true,
		},
		{
			name:          "unset_watermark_skipped",
			highWatermark: 0,
			offset:        9,
			wantRecorded:  false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				cfg := DefaultConsumerConfig()
				cfg.Topic = synthTopicName
				ctx, cancel := context.WithCancel(t.Context())
				t.Cleanup(cancel)

				fakeClient := new(fakeConsumerClient{
					onPoll: func(call int) kgo.Fetches {
						if call == 1 {
							return buildSinglePartitionFetches(cfg.Topic, tc.highWatermark, []*kgo.Record{
								new(kgo.Record{Topic: cfg.Topic, Partition: 0, Offset: tc.offset}),
							})
						}
						cancel()
						return nil
					},
				})

				reg := prometheus.NewRegistry()
				m := telemetry.NewMetrics(reg)
				consumer := newTestConsumer(t, fakeClient, cfg, nil, nil)
				consumer.SetMetrics(m)
				if err := consumer.Start(ctx); err != nil {
					t.Fatalf("unexpected consumer error: %v", err)
				}

				got, ok := gatherGaugeValue(t, reg, "lateledger_kafka_consumer_lag")
				if ok != tc.wantRecorded {
					t.Fatalf("lag recorded = %v, want %v (value=%v)", ok, tc.wantRecorded, got)
				}
				if tc.wantRecorded && got != tc.wantLag {
					t.Fatalf("lag = %v, want %v", got, tc.wantLag)
				}
			})
		})
	}
}

func TestFranzConsumer_RewindsCursorOnFailedBatch(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultConsumerConfig()
		repo := new(fakeInboxRepo)
		codec := NewJSONCodec()
		proc := NewBatchProcessor(repo, codec, cfg.ConsumerGroup, cfg.Topic)
		proc.SetPartitionFencingToken(0, 1)

		tenantID := uuid.New()
		p10, err := codec.Encode(newTestUsageEvent(t, tenantID, "evt-rewind-10", 100, "idem-rewind-10"))
		if err != nil {
			t.Fatalf("encode p10: %v", err)
		}
		p11, err := codec.Encode(newTestUsageEvent(t, tenantID, "evt-rewind-11", 100, "idem-rewind-11"))
		if err != nil {
			t.Fatalf("encode p11: %v", err)
		}
		p12, err := codec.Encode(newTestUsageEvent(t, tenantID, "evt-rewind-12", 100, "idem-rewind-12"))
		if err != nil {
			t.Fatalf("encode p12: %v", err)
		}

		allRecords := [...]*kgo.Record{
			new(kgo.Record{Topic: cfg.Topic, Partition: 0, Offset: 10, Value: p10}),
			new(kgo.Record{Topic: cfg.Topic, Partition: 0, Offset: 11, Value: p11}),
			new(kgo.Record{Topic: cfg.Topic, Partition: 0, Offset: 12, Value: p12}),
		}

		var cursor atomic.Int64
		cursor.Store(10)

		var txAttempts atomic.Int32
		proc.setTxBeginner(func(context.Context) (pgx.Tx, error) {
			if txAttempts.Add(1) == 1 {
				return nil, errors.New("transient postgres connection error")
			}
			tx, _ := newFakeTx(t, 1, -1, nil)
			return tx, nil
		})

		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)

		fakeClient := new(fakeConsumerClient{
			onSetOffsets: func(offsets map[string]map[int32]kgo.EpochOffset) {
				if eo, ok := offsets[cfg.Topic][0]; ok {
					cursor.Store(eo.Offset)
				}
			},
			onPoll: func(_ int) kgo.Fetches {
				cur := cursor.Load()
				switch cur {
				case 10:
					cursor.Store(12)
					return buildSinglePartitionFetches(cfg.Topic, 13, allRecords[:2])
				case 12:
					cursor.Store(13)
					return buildSinglePartitionFetches(cfg.Topic, 13, allRecords[2:])
				default:
					cancel()
					return nil
				}
			},
		})

		consumer := newTestConsumer(t, fakeClient, cfg, repo, proc)
		if startErr := consumer.Start(ctx); startErr != nil {
			t.Fatalf("unexpected consumer error: %v", startErr)
		}

		recorded := repo.recorded()
		if len(recorded) != 3 {
			t.Fatalf("F-FIN-001 VIOLATION: expected all 3 events recorded after rewind, got %d", len(recorded))
		}
		snap := fakeClient.snapshot()
		if len(snap.rewindOffsets) == 0 || snap.rewindOffsets[0][0] != 10 {
			t.Fatalf("expected SetOffsets rewind to offset 10, got %+v", snap.rewindOffsets)
		}
	})
}

func TestFranzConsumer_DLQRoutingIsolatesCorruptRecord(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		dlqErr             error
		name               string
		wantCommittedCount int
		wantDLQCount       int
		wantRewindOffset   int64
		wantErr            bool
	}{
		{
			name:               "valid_records_persisted_and_corrupt_record_routed_to_dlq",
			wantCommittedCount: 3,
			wantDLQCount:       1,
		},
		{
			name:               "dlq_produce_failure_rewinds_without_committing_poison_offset",
			dlqErr:             errors.New("dlq broker unavailable"),
			wantCommittedCount: 1,
			wantDLQCount:       0,
			wantRewindOffset:   11,
			wantErr:            true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				cfg := DefaultConsumerConfig()
				cfg.MaxConsumeRetries = 1
				repo := new(fakeInboxRepo)
				codec := NewJSONCodec()
				proc := NewBatchProcessor(repo, codec, cfg.ConsumerGroup, cfg.Topic)
				proc.SetPartitionFencingToken(0, 1)

				tenantID := uuid.New()
				p10, err := codec.Encode(newTestUsageEvent(t, tenantID, "evt-dlq-10", 100, "idem-dlq-10"))
				if err != nil {
					t.Fatalf("encode p10: %v", err)
				}
				p12, err := codec.Encode(newTestUsageEvent(t, tenantID, "evt-dlq-12", 100, "idem-dlq-12"))
				if err != nil {
					t.Fatalf("encode p12: %v", err)
				}

				var txSeq atomic.Int64
				proc.setTxBeginner(func(context.Context) (pgx.Tx, error) {
					last := txSeq.Load() - 1
					if last < 0 {
						last = -1
					}
					tx, _ := newFakeTx(t, 1, last, nil)
					return tx, nil
				})

				batch := []*kgo.Record{
					new(kgo.Record{Topic: cfg.Topic, Partition: 0, Offset: 10, Value: p10}),
					new(kgo.Record{Topic: cfg.Topic, Partition: 0, Offset: 11, Value: []byte("{corrupt-json")}),
					new(kgo.Record{Topic: cfg.Topic, Partition: 0, Offset: 12, Value: p12}),
				}

				ctx, cancel := context.WithCancel(t.Context())
				t.Cleanup(cancel)

				var cursor atomic.Int64
				cursor.Store(10)

				fakeClient := new(fakeConsumerClient{
					onSetOffsets: func(offsets map[string]map[int32]kgo.EpochOffset) {
						if eo, ok := offsets[cfg.Topic][0]; ok {
							cursor.Store(eo.Offset)
						}
					},
					onPoll: func(_ int) kgo.Fetches {
						switch cursor.Load() {
						case 10:
							cursor.Store(13)
							return buildSinglePartitionFetches(cfg.Topic, 13, batch)
						case 11:
							cursor.Store(13)
							return buildSinglePartitionFetches(cfg.Topic, 13, batch[1:])
						default:
							cancel()
							return nil
						}
					},
				})

				dlq := new(fakeDLQProducer{err: tc.dlqErr})
				consumer := newTestConsumer(t, fakeClient, cfg, repo, proc)
				consumer.setDLQProducer(dlq)

				startErr := consumer.Start(ctx)
				if tc.wantErr {
					if startErr == nil {
						t.Fatal("expected error when dlq retries exhausted, got nil")
					}
				} else if startErr != nil {
					t.Fatalf("unexpected consumer error: %v", startErr)
				}

				snap := fakeClient.snapshot()
				if len(snap.committedRecords) != tc.wantCommittedCount {
					t.Fatalf("committedRecords = %d, want %d", len(snap.committedRecords), tc.wantCommittedCount)
				}
				if gotDLQ := len(dlq.snapshot()); gotDLQ != tc.wantDLQCount {
					t.Fatalf("dlq records = %d, want %d", gotDLQ, tc.wantDLQCount)
				}
				if tc.wantErr {
					if len(snap.rewindOffsets) == 0 || snap.rewindOffsets[0][0] != tc.wantRewindOffset {
						t.Fatalf("expected rewind to offset %d, got %+v", tc.wantRewindOffset, snap.rewindOffsets)
					}
					if len(repo.recorded()) != 1 {
						t.Fatalf("expected only offset 10 persisted before failed dlq at 11, got %d", len(repo.recorded()))
					}
				} else if len(repo.recorded()) != 2 {
					t.Fatalf("expected both valid records (10, 12) persisted, got %d", len(repo.recorded()))
				}
			})
		})
	}
}

func TestFranzConsumer_BoundedRetryHaltsWithoutCommitOrDLQ(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultConsumerConfig()
		cfg.MaxConsumeRetries = 2
		repo := new(fakeInboxRepo)
		codec := NewJSONCodec()
		proc := NewBatchProcessor(repo, codec, cfg.ConsumerGroup, cfg.Topic)
		proc.SetPartitionFencingToken(0, 1)

		payload, err := codec.Encode(newTestUsageEvent(t, uuid.New(), "evt-bounded-01", 100, "idem-bounded-01"))
		if err != nil {
			t.Fatalf("encode: %v", err)
		}

		proc.setTxBeginner(func(context.Context) (pgx.Tx, error) {
			return nil, errors.New("postgres outage")
		})

		var cursor atomic.Int64
		cursor.Store(50)
		rec := new(kgo.Record{Topic: cfg.Topic, Partition: 0, Offset: 50, Value: payload})

		fakeClient := new(fakeConsumerClient{
			onSetOffsets: func(offsets map[string]map[int32]kgo.EpochOffset) {
				if eo, ok := offsets[cfg.Topic][0]; ok {
					cursor.Store(eo.Offset)
				}
			},
			onPoll: func(_ int) kgo.Fetches {
				if cursor.Load() == 50 {
					cursor.Store(51)
					return buildSinglePartitionFetches(cfg.Topic, 51, []*kgo.Record{rec})
				}
				return nil
			},
		})

		dlq := new(fakeDLQProducer)
		consumer := newTestConsumer(t, fakeClient, cfg, repo, proc)
		consumer.setDLQProducer(dlq)

		startErr := consumer.Start(t.Context())
		if startErr == nil {
			t.Fatal("expected bounded retry exhaustion error, got nil")
		}
		snap := fakeClient.snapshot()
		if len(snap.committedRecords) != 0 {
			t.Fatalf("expected 0 committed records on retry exhaustion, got %d", len(snap.committedRecords))
		}
		if len(snap.rewindOffsets) != 3 {
			t.Fatalf("expected 3 rewinds (1 initial + 2 retries), got %d", len(snap.rewindOffsets))
		}
		if len(dlq.snapshot()) != 0 {
			t.Fatalf("transient outage must not route valid records to DLQ, got %d", len(dlq.snapshot()))
		}
	})
}

func TestFranzConsumer_RewindsAndRecoversOn40001(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultConsumerConfig()
		cfg.MaxConsumeRetries = 2
		winID := "win-race-40001"
		repo := new(fakeInboxRepo{
			windowsByID: map[string]*domain.BillingWindow{
				winID: new(domain.BillingWindow{
					WindowID: winID,
					MeterID:  synthMeterID,
					Status:   domain.WindowStateOpen,
				}),
			},
		})
		codec := NewJSONCodec()
		proc := NewBatchProcessor(repo, codec, cfg.ConsumerGroup, cfg.Topic)
		proc.SetPartitionFencingToken(0, 1)

		ev := newTestUsageEvent(t, uuid.New(), "evt-40001-01", 250, "idem-40001-01")
		ev.TargetWindowID = winID
		payload, err := codec.Encode(ev)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}

		var attempt atomic.Int32
		proc.setTxBeginner(func(context.Context) (pgx.Tx, error) {
			if attempt.Add(1) == 1 {
				tx, _ := newFakeTx(t, 1, -1, func() error {
					return new(pgconn.PgError{Code: postgres.SQLStateSerializationFailure, Message: "could not serialize access"})
				})
				tx.rollbackFunc = func() error {
					repo.mu.Lock()
					clear(repo.seenIdempotency)
					repo.recordedEvents = nil
					repo.mu.Unlock()
					return nil
				}
				return tx, nil
			}
			repo.mu.Lock()
			repo.windowsByID[winID].Status = domain.WindowStateClosed
			repo.mu.Unlock()
			tx, _ := newFakeTx(t, 1, -1, nil)
			return tx, nil
		})

		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)

		var cursor atomic.Int64
		cursor.Store(20)
		rec := new(kgo.Record{Topic: cfg.Topic, Partition: 0, Offset: 20, Value: payload})

		fakeClient := new(fakeConsumerClient{
			onSetOffsets: func(offsets map[string]map[int32]kgo.EpochOffset) {
				if eo, ok := offsets[cfg.Topic][0]; ok {
					cursor.Store(eo.Offset)
				}
			},
			onPoll: func(_ int) kgo.Fetches {
				if cursor.Load() == 20 {
					cursor.Store(21)
					return buildSinglePartitionFetches(cfg.Topic, 21, []*kgo.Record{rec})
				}
				cancel()
				return nil
			},
		})

		dlq := new(fakeDLQProducer)
		consumer := newTestConsumer(t, fakeClient, cfg, repo, proc)
		consumer.setDLQProducer(dlq)

		if startErr := consumer.Start(ctx); startErr != nil {
			t.Fatalf("unexpected consumer error: %v", startErr)
		}
		if len(dlq.snapshot()) != 0 {
			t.Fatalf("40001 must never route valid event to DLQ, got %d", len(dlq.snapshot()))
		}
		if len(repo.recorded()) != 1 {
			t.Fatalf("expected 1 recorded event after 40001 recovery, got %d", len(repo.recorded()))
		}
		if len(repo.adjustments()) != 1 {
			t.Fatalf("expected 1 late adjustment after window closed, got %d", len(repo.adjustments()))
		}
		snap := fakeClient.snapshot()
		if len(snap.rewindOffsets) != 1 || snap.rewindOffsets[0][0] != 20 {
			t.Fatalf("expected 1 rewind to offset 20, got %+v", snap.rewindOffsets)
		}
		if len(snap.committedRecords) != 1 || snap.committedRecords[0].Offset != 20 {
			t.Fatalf("expected offset 20 committed after recovery, got %+v", snap.committedRecords)
		}
	})
}

func TestFranzConsumer_ZombieConsumerRewindsWithoutCommitOrDLQ(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultConsumerConfig()
		repo := new(fakeInboxRepo)
		codec := NewJSONCodec()
		proc := NewBatchProcessor(repo, codec, cfg.ConsumerGroup, cfg.Topic)
		proc.SetPartitionFencingToken(0, 1)

		payload, err := codec.Encode(newTestUsageEvent(t, uuid.New(), "evt-zombie-01", 100, "idem-zombie-01"))
		if err != nil {
			t.Fatalf("encode: %v", err)
		}

		tx, _ := newFakeTx(t, 9, -1, nil)
		proc.setTxBeginner(func(context.Context) (pgx.Tx, error) {
			return tx, nil
		})

		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)

		fakeClient := new(fakeConsumerClient{
			onPoll: func(call int) kgo.Fetches {
				if call == 1 {
					return buildSinglePartitionFetches(cfg.Topic, 10, []*kgo.Record{
						new(kgo.Record{Topic: cfg.Topic, Partition: 0, Offset: 5, Value: payload}),
					})
				}
				cancel()
				return nil
			},
		})

		dlq := new(fakeDLQProducer)
		consumer := newTestConsumer(t, fakeClient, cfg, repo, proc)
		consumer.setDLQProducer(dlq)

		if startErr := consumer.Start(ctx); startErr != nil {
			t.Fatalf("unexpected error on zombie detection: %v", startErr)
		}
		snap := fakeClient.snapshot()
		if len(snap.committedRecords) != 0 {
			t.Fatalf("zombie must not commit offsets, got %d", len(snap.committedRecords))
		}
		if len(snap.rewindOffsets) != 1 || snap.rewindOffsets[0][0] != 5 {
			t.Fatalf("expected rewind to offset 5, got %+v", snap.rewindOffsets)
		}
		if len(dlq.snapshot()) != 0 {
			t.Fatalf("zombie must not DLQ records, got %d", len(dlq.snapshot()))
		}
	})
}

func TestFranzDLQProducer_ValidationAndErrors(t *testing.T) {
	t.Parallel()

	invalidCfg := DefaultProducerConfig()
	invalidCfg.Brokers = nil
	if _, err := NewFranzDLQProducer(invalidCfg); err == nil {
		t.Fatal("expected error for invalid dlq producer config")
	}

	dlqProd, err := NewFranzDLQProducer(DefaultProducerConfig())
	if err != nil {
		t.Fatalf("NewFranzDLQProducer(DefaultProducerConfig()): %v", err)
	}
	defer func() {
		_ = dlqProd.Close()
	}()

	if prodErr := dlqProd.ProduceDLQ(t.Context(), nil, errors.New("boom")); prodErr == nil {
		t.Fatal("expected error for nil record")
	}

	var emptyProd FranzDLQProducer
	if prodErr := emptyProd.ProduceDLQ(t.Context(), new(kgo.Record{Offset: 1}), errors.New("boom")); prodErr == nil {
		t.Fatal("expected error for nil client")
	}
	if closeErr := emptyProd.Close(); closeErr != nil {
		t.Fatalf("unexpected close error: %v", closeErr)
	}

	cfg := DefaultConsumerConfig()
	cfg.DLQTopic = "lateledger.usage.events.dlq.v1"
	consumerWithDLQ, err := NewConsumer(cfg, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewConsumer with DLQTopic failed: %v", err)
	}
	if closeErr := consumerWithDLQ.drainAndClose(); closeErr != nil {
		t.Fatalf("drainAndClose with DLQ failed: %v", closeErr)
	}
}

func TestIsPermanentDataError_AndBackoffHelpers(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		err  error
		name string
		want bool
	}{
		{name: "corrupt_record", err: new(CorruptRecordError{Offset: 1, Cause: errors.New("bad json")}), want: true},
		{name: "check_violation_23514", err: new(pgconn.PgError{Code: sqlStateCheckViolation}), want: true},
		{name: "invalid_text_22P02", err: new(pgconn.PgError{Code: sqlStateInvalidTextRepr}), want: true},
		{name: "numeric_overflow_22003", err: new(pgconn.PgError{Code: sqlStateNumericOutOfRange}), want: true},
		{name: "serialization_40001_not_permanent", err: new(pgconn.PgError{Code: postgres.SQLStateSerializationFailure}), want: false},
		{name: "generic_error_not_permanent", err: errors.New("dial tcp timeout"), want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := isPermanentDataError(tc.err); got != tc.want {
				t.Fatalf("isPermanentDataError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

type fakeAssignQuerier struct {
	err        error
	lastSQL    string
	token      int64
	lastOffset int64
}

func (q *fakeAssignQuerier) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	q.lastSQL = sql
	if q.err != nil {
		return new(stubRow{scanFunc: func(...any) error { return q.err }})
	}
	return new(stubRow{token: q.token, lastOffset: q.lastOffset, hasStatic: true})
}

func TestFranzConsumer_RebalanceCallbacks(t *testing.T) {
	t.Parallel()

	cfg := DefaultConsumerConfig()
	cfg.Topic = synthTopicName
	proc := NewBatchProcessor(nil, nil, cfg.ConsumerGroup, cfg.Topic)
	consumer := NewConsumerWithClient(nil, cfg, nil, proc, nil)

	consumer.onPartitionsAssigned(t.Context(), nil, map[string][]int32{cfg.Topic: {0}})
	consumer.onPartitionsRevoked(t.Context(), nil, map[string][]int32{cfg.Topic: {0}})
	consumer.onPartitionsLost(t.Context(), nil, map[string][]int32{cfg.Topic: {0}})

	setter := new(fakeConsumerClient)
	querier := new(fakeAssignQuerier{token: 7, lastOffset: 41})
	consumer.assignPartitions(t.Context(), querier, setter, map[string][]int32{cfg.Topic: {2}})
	if gotTok := proc.GetPartitionFencingToken(2); gotTok != 7 {
		t.Fatalf("expected fencing token 7 for partition 2, got %d", gotTok)
	}
	if querier.lastSQL != upsertFencingTokenSQL {
		t.Fatalf("expected unannotated SQL when no traceparent in ctx, got %q", querier.lastSQL)
	}
	snap := setter.snapshot()
	if len(snap.rewindOffsets) != 1 || snap.rewindOffsets[0][2] != 42 {
		t.Fatalf("expected SetOffsets(42) on partition 2, got %+v", snap.rewindOffsets)
	}

	traceID, err := trace.TraceIDFromHex(synthTraceIDHex)
	if err != nil {
		t.Fatalf("parse trace ID: %v", err)
	}
	spanID, err := trace.SpanIDFromHex(synthSpanIDHex)
	if err != nil {
		t.Fatalf("parse span ID: %v", err)
	}
	tracedCtx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	}))
	tracedQuerier := new(fakeAssignQuerier{token: 9, lastOffset: 50})
	consumer.assignPartitions(tracedCtx, tracedQuerier, setter, map[string][]int32{cfg.Topic: {5}})
	wantPrefix := "/* traceparent='" + synthTraceParentHex + "' */ "
	if tracedQuerier.lastSQL != wantPrefix+upsertFencingTokenSQL {
		t.Fatalf("F-NEW-004 VIOLATION: assignPartitions SQL = %q, want prefix %q", tracedQuerier.lastSQL, wantPrefix)
	}

	setterNoOffset := new(fakeConsumerClient)
	consumer.assignPartitions(t.Context(), new(fakeAssignQuerier{token: 8, lastOffset: -1}), setterNoOffset, map[string][]int32{cfg.Topic: {3}})
	if gotTok := proc.GetPartitionFencingToken(3); gotTok != 8 {
		t.Fatalf("expected fencing token 8 for partition 3, got %d", gotTok)
	}
	if gotSet := len(setterNoOffset.snapshot().rewindOffsets); gotSet != 0 {
		t.Fatalf("expected no SetOffsets when lastOffset < 0, got %d", gotSet)
	}

	consumer.assignPartitions(t.Context(), new(fakeAssignQuerier{err: errors.New("db error")}), setterNoOffset, map[string][]int32{cfg.Topic: {4}})
	if gotTok := proc.GetPartitionFencingToken(4); gotTok != defaultFencingToken {
		t.Fatalf("expected default fencing token on query error, got %d", gotTok)
	}
}

func TestKafkaErrorFormatting(t *testing.T) {
	t.Parallel()

	corruptErr := new(CorruptRecordError{Offset: 9, Cause: errors.New("bad payload")})
	if corruptErr.Error() == "" {
		t.Fatal("expected non-empty CorruptRecordError message")
	}
	conflictErr := new(serializationConflictError{op: "commit", cause: errors.New("40001")})
	if conflictErr.Error() == "" {
		t.Fatal("expected non-empty serializationConflictError message")
	}
}
