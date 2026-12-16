# Lateledger

<p align="center">
  <img src="logo.jpeg" alt="Lateledger" width="256">
</p>

Lateledger meters usage against tenant quotas in real time and seals closed billing windows using exact `int64` micro-unit arithmetic. Redis performs atomic Lua quota admission with a circuit breaker that falls back to PostgreSQL row locking when Redis is unavailable or exceeds `2^53 - 1` bounds.

Admitted events write to a Kafka WAL (`acks=all`), drain idempotently into a PostgreSQL ledger under `FORCE ROW LEVEL SECURITY`, and seal into immutable billing windows (`OPEN -> PENDING_CLOSE -> CLOSED`) via `SERIALIZABLE` transactions and SHA-256 Merkle checksums. One binary ships four commands: `serve` (modes `all`, `ingest`, `consumer`, `closer`), `migrate`, `healthcheck`, and `replay`.

## Run

Requires Go 1.27.5, PostgreSQL 16+, Redis 8.8+, and Apache Kafka 4.4+. Configuration merges in ascending precedence: `DefaultConfig()` < YAML (`LATELEDGER_CONFIG` or [`deploy/lateledger.yaml`](deploy/lateledger.yaml)) < `LATELEDGER_*` environment variables (with `*_FILE` variants reading secrets from mounted files).

Populate secret files under `deploy/secrets/` (or override paths via `*_FILE` environment variables such as `POSTGRES_PASSWORD_FILE`, `LATELEDGER_DATABASE_URL_FILE`, `LATELEDGER_DATABASE_MIGRATION_URL_FILE`, `LATELEDGER_REDIS_PASSWORD_FILE`, `LATELEDGER_AUTH_STATIC_TOKEN_FILE`, `LATELEDGER_AUTH_HMAC_SECRET_FILE`, and `GRAFANA_ADMIN_PASSWORD_FILE`), set the required environment variables, and start the compose stack:

```bash
export POSTGRES_DB=lateledger POSTGRES_USER=lateledger KAFKA_CLUSTER_ID=lateledger-local
export GRAFANA_ADMIN_USER=admin LATELEDGER_REDIS_ADDR=redis:6379 LATELEDGER_KAFKA_BROKERS=kafka:9092
docker compose -f deploy/compose.yaml up -d
```

To build and run locally, or run the full local quality gate (`task check`):

```bash
go build -o lateledger ./cmd/lateledger
./lateledger migrate --config deploy/lateledger.yaml
./lateledger serve --config deploy/lateledger.yaml --mode all
task check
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
