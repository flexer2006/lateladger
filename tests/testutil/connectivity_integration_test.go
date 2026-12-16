//go:build integration

package testutil

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	connectivityTimeout  = 5 * time.Second
	synthConnKey         = "key-synth-conn-001"
	synthConnValue       = "val-synth-conn-001"
	synthConnTopicPrefix = "topic-synth-conn"
	pollSingleRecord     = 1
)

func TestTestutil_RealContainersConnectivity(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), connectivityTimeout)
	defer cancel()

	pgURL := ResolvePostgresURL()
	pgPool, err := pgxpool.New(ctx, pgURL)
	if err != nil {
		t.Fatalf("pg error: %v", err)
	}
	defer pgPool.Close()

	if pingErr := pgPool.Ping(ctx); pingErr != nil {
		t.Fatalf("pg ping: %v", pingErr)
	}

	redisAddr := ResolveRedisAddr()
	rdb := redis.NewClient(new(redis.Options{Addr: redisAddr, ContextTimeoutEnabled: true}))
	defer func() { _ = rdb.Close() }()
	if pingErr := rdb.Ping(ctx).Err(); pingErr != nil {
		t.Fatalf("redis ping: %v", pingErr)
	}

	topic := NextSyntheticID(synthConnTopicPrefix)
	cl, err := NewLiveKafkaClient()
	if err != nil {
		t.Fatalf("kafka error: %v", err)
	}
	defer cl.Close()

	if pingErr := cl.Ping(ctx); pingErr != nil {
		t.Fatalf("kafka ping: %v", pingErr)
	}

	record := new(kgo.Record{
		Topic: topic,
		Key:   []byte(synthConnKey),
		Value: []byte(synthConnValue),
	})
	if prErr := cl.ProduceSync(ctx, record).FirstErr(); prErr != nil {
		t.Fatalf("kafka produce failed: %v", prErr)
	}

	consumerCl, err := NewLiveKafkaClient(
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatalf("kafka consumer create failed: %v", err)
	}
	defer consumerCl.Close()

	fetches := consumerCl.PollRecords(ctx, pollSingleRecord)
	if fetches.IsClientClosed() {
		t.Fatal("client closed while polling")
	}
	if pollErr := fetches.Err0(); pollErr != nil {
		t.Fatalf("poll error: %v", pollErr)
	}
	iter := fetches.RecordIter()
	if iter.Done() {
		t.Fatal("expected at least 1 record in fetch")
	}
	fetched := iter.Next()
	if string(fetched.Key) != synthConnKey || string(fetched.Value) != synthConnValue {
		t.Fatalf("record mismatch: key=%s, val=%s", fetched.Key, fetched.Value)
	}
}
