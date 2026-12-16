# Lateledger

<p align="center">
  <img src="logo.jpeg" alt="Lateledger" width="256">
</p>

Lateledger meters usage against tenant quotas in real time and seals closed billing windows using exact `int64` micro-unit arithmetic. Redis performs atomic Lua quota admission with a circuit breaker that falls back to PostgreSQL row locking when Redis is unavailable or exceeds `2^53 - 1` bounds.

Admitted events write to a Kafka WAL (`acks=all`), drain idempotently into a PostgreSQL ledger under `FORCE ROW LEVEL SECURITY`, and seal into immutable billing windows (`OPEN -> PENDING_CLOSE -> CLOSED`) via `SERIALIZABLE` transactions and SHA-256 Merkle checksums. One binary ships four commands: `serve` (modes `all`, `ingest`, `consumer`, `closer`), `migrate`, `healthcheck`, and `replay`.

## Run

Requires Go 1.27.4, PostgreSQL 16+, Redis 8.8+, and Apache Kafka 4.4+. Configuration merges in ascending precedence: `DefaultConfig()` < YAML (`LATELEDGER_CONFIG` or [`deploy/lateledger.yaml`](deploy/lateledger.yaml)) < `LATELEDGER_*` environment variables.

Start the compose stack with the required environment variables (`POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `KAFKA_CLUSTER_ID`, plus compose service credentials/URLs), apply migrations, and start the server:

```bash
export POSTGRES_DB=lateledger POSTGRES_USER=lateledger POSTGRES_PASSWORD=secret KAFKA_CLUSTER_ID=lateledger-local
docker compose -f deploy/compose.yaml up -d
./bin/lateledger migrate --config deploy/lateledger.yaml
./bin/lateledger serve --config deploy/lateledger.yaml --mode all
```

Build the runtime container image from [`deploy/Dockerfile`](deploy/Dockerfile):

```bash
docker build -t lateledger:local -f deploy/Dockerfile .
```

## API

gRPC (`:8443`, TLS 1.3 / mTLS or loopback `insecure_dev_plaintext`) serves `IngestService` (`IngestUsage`, `IngestStream`), `CloserService` (`CloseWindow`), `QuotaService` (`TopUpQuota`), `QueryService` (`GetAccountBalance`), and gRPC Health. Contracts live under [`api/proto/lateledger/ingest/v1`](api/proto/lateledger/ingest/v1).

HTTP telemetry (`:9090`) serves `GET /livez`, `GET /healthz`, `GET /readyz` (`200` when PostgreSQL is healthy even with the Redis circuit breaker open; `503` otherwise), `GET /metrics` (OpenMetrics), and opt-in loopback `/debug/pprof/*`. Specification: [`api/openapi.yaml`](api/openapi.yaml).

## Flow

```mermaid
flowchart LR
  C["gRPC Clients"] -->|"IngestUsage / IngestStream"| G["gRPC Ingest (:8443)"]
  G -->|"Atomic Lua / CB"| R[("Redis 8.8 Cache")]
  G -->|"Pessimistic Fallback"| PG[("PostgreSQL 16 + RLS")]
  G -->|"acks=all"| K[("Kafka 4.4 WAL")]
  K -->|"Inbox Dedup"| CON["Kafka Consumer"]
  CON -->|"Commit Tx -> Commit Offset"| PG
  CLS["Window Closer"] -->|"SERIALIZABLE + SHA-256 Seal"| PG
```

## License

[MIT](LICENSE)
