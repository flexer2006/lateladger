//go:build integration

package kafka

import (
	"context"
	_ "embed"
	"fmt"
	"net"
	"os"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/postgres"
	"github.com/flexer2006/lateledger/tests/dockertunnel"
)

//go:embed testdata/sql/show_transaction_isolation.sql
var showTransactionIsolationSQL string

const (
	pgContainerName    = "lateledger-postgres"
	pgContainerPort    = "5432"
	kafkaContainerName = "lateledger-kafka"
	kafkaContainerPort = "9092"
)

func openIntegrationPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	dsn := os.Getenv("LATELEDGER_DATABASE_URL")
	if dsn == "" {
		pgCfg := postgres.DefaultConfig()
		if !dockertunnel.IsTCPReachable(ctx, net.JoinHostPort(pgCfg.Host, pgContainerPort)) {
			if tunnelAddr, tunErr := dockertunnel.StartForTest(t, pgContainerName, pgContainerPort); tunErr == nil {
				if host, portStr, splitErr := net.SplitHostPort(tunnelAddr); splitErr == nil {
					pgCfg.Host = host
					var port int
					if _, scanErr := fmt.Sscan(portStr, &port); scanErr == nil && port > 0 {
						pgCfg.Port = port
					}
				}
			}
		}
		dsn = pgCfg.DSN()
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)

	if pingErr := pool.Ping(ctx); pingErr != nil {
		t.Fatalf("postgres not reachable for integration test: %v", pingErr)
	}
	return pool
}

func TestBatchProcessor_BeginTx_SerializableIsolation(t *testing.T) {
	pool := openIntegrationPool(t)
	ctx := t.Context()

	repo := postgres.NewRepository(pool)
	proc := NewBatchProcessor(repo, NewJSONCodec(), synthGroupID, synthTopicName)

	tx, err := proc.beginTx(ctx)
	if err != nil {
		t.Fatalf("proc.beginTx failed: %v", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	var isoLevel string
	if scanErr := tx.QueryRow(ctx, showTransactionIsolationSQL).Scan(&isoLevel); scanErr != nil {
		t.Fatalf("SHOW transaction_isolation failed: %v", scanErr)
	}
	if isoLevel != "serializable" {
		t.Fatalf("F-FIN-002 VIOLATION: BatchProcessor transaction_isolation = %q, want %q", isoLevel, "serializable")
	}
}

func TestFranzProducer_ProducesToHardenedKafka(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	brokerAddr := os.Getenv("LATELEDGER_KAFKA_BROKERS")
	var extraOpts []kgo.Opt
	if brokerAddr == "" {
		directAddr := "127.0.0.1:" + kafkaContainerPort
		if dockertunnel.IsTCPReachable(ctx, directAddr) {
			brokerAddr = directAddr
		} else if tunnelAddr, tunErr := dockertunnel.StartForTest(t, kafkaContainerName, kafkaContainerPort); tunErr == nil {
			brokerAddr = tunnelAddr
			extraOpts = append(extraOpts, kgo.Dialer(func(dialCtx context.Context, _, _ string) (net.Conn, error) {
				return new(net.Dialer{Timeout: 2 * time.Second}).DialContext(dialCtx, "tcp", tunnelAddr)
			}))
		} else {
			t.Fatalf("kafka not reachable for integration test: %v", tunErr)
		}
	}

	topic := "lateledger.integ.compression." + uuid.New().String()
	cfg := DefaultProducerConfig()
	cfg.Brokers = []string{brokerAddr}
	cfg.Topic = topic

	extraOpts = append(extraOpts, kgo.AllowAutoTopicCreation())
	producer, err := newFranzProducerWithOpts(cfg, NewJSONCodec(), extraOpts...)
	if err != nil {
		t.Fatalf("newFranzProducerWithOpts: %v", err)
	}
	defer func() {
		_ = producer.Close()
	}()

	now := time.Now().UTC()
	ev := new(domain.UsageEvent{
		TenantID:       uuid.New(),
		EventID:        "evt-integ-gzip-01",
		AccountID:      "acct-integ-gzip-01",
		MeterID:        "meter-integ-gzip-01",
		Amount:         100,
		IdempotencyKey: "idem-integ-gzip-01",
		EventTime:      now,
		ArrivalTime:    now,
		Status:         domain.UsageEventStatusAccepted,
	})
	if prodErr := producer.ProduceUsageEvent(ctx, ev); prodErr != nil {
		t.Fatalf("ProduceUsageEvent failed against hardened kafka: %v", prodErr)
	}
}
