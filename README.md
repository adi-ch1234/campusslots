# CampusSlots

[![CI](https://github.com/adi-ch1234/campusslots/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/adi-ch1234/campusslots/actions/workflows/ci.yml)

**CampusSlots** is a concurrency-safe, event-driven workshop seat-booking backend written in **Go**. It is engineered to guarantee **zero overbooking** under flash-sale write contention, **idempotent request retries**, **fail-fast Redis cache degradation**, **at-least-once event delivery with idempotent consumption**, and **out-of-the-box Prometheus + Grafana observability**.

---

## Architecture

```text
                      ┌──────────────────────────────────────────────────┐
                      │                 cmd/api (:8080)                  │
                      │                                                  │
Client ──► HTTP Mux ──┼──► WorkshopService ──┬──► Redis (Cache-Aside)    │
          (Metrics,   │                      └──► PostgreSQL             │
           Recovery,  │                                                  │
           Logging,   ├──► RegistrationService ──► PostgreSQL ACID TX    │
           Timeout)   │      (atomic seat UPDATE / FOR UPDATE lock       │
                      │       + idempotency_keys + outbox_events)        │
                      │                                                  │
                      │    OutboxPublisher (background goroutine)        │
                      └──────────────────────┬───────────────────────────┘
                                             │ polls PENDING rows & publishes
                                             ▼
                                   Apache Kafka (KRaft)
                               topic: registration.events (3 partitions)
                                             │ key = registration_id
                                             ▼
                      ┌──────────────────────────────────────────────────┐
                      │                cmd/worker (:8081)                │
                      │  Manual offset commits + exponential backoff     │
                      │  Atomic TX: processed_events (ON CONFLICT)       │
                      │             + notification_logs                  │
                      └──────────────────────────────────────────────────┘
                                             ▲
                      Prometheus (:9090) scrapes /metrics on :8080 & :8081
                                             │
                                      Grafana (:3000)
```

### Core Engineering Guarantees

* **Zero Overbooking & Deadlock-Free Concurrency:** Seat booking executes an atomic conditional `UPDATE workshops SET available_seats = available_seats - 1 ... WHERE status = 'OPEN' AND available_seats > 0` inside a PostgreSQL transaction (acquiring an implicit row lock in a single statement), while cancellations acquire an explicit `SELECT ... FOR UPDATE` on `workshops` first so both paths lock tables in identical order (`workshops` → `registrations`) with zero deadlocks.
* **Request Idempotency:** `POST /v1/registrations` supports an optional `Idempotency-Key` header (explicitly blank values are rejected with `400 Bad Request`) hashed against the request payload. Safe client retries return the original `registration_id` (`201 Created`) without double-decrementing seats; reusing a key with a different payload returns `409 Conflict`.
* **Cache-Aside & Fail-Fast Degradation:** `WorkshopService` caches workshop reads in Redis and invalidates keys *outside* database transactions (only when seat counts actually change). Redis operations are capped with a `200ms` child-context budget, zero command retries (`MaxRetries: -1`), and `DialerRetries: 1` so a Redis outage never exhausts the `5s` HTTP request timeout—reads fall back cleanly to PostgreSQL with `0.00%` request failures.
* **Transactional Outbox & Idempotent Kafka Worker:** State changes and `outbox_events` inserts commit atomically in one PostgreSQL transaction. A background publisher forwards pending rows to Kafka (`franz-go`) keyed by `registration_id` for per-aggregate ordering. `cmd/worker` uses manual offset commits, exponential backoff for transient DB errors, poison-pill isolation, and atomic deduplication via `INSERT INTO processed_events ... ON CONFLICT DO NOTHING`.
* **Observability as Code:** Isolated Prometheus registries expose bounded-cardinality HTTP metrics (`mux.Handler` / `r.Pattern`), Redis cache hit ratios, live outbox backlog gauges, and worker outcomes—automatically wired into an 8-panel Grafana dashboard.

---

## Tech Stack

| Layer | Technology |
| :--- | :--- |
| Language & HTTP | Go 1.27 (`net/http`, `slog`, Handler → Service → Repository) |
| Primary Database | PostgreSQL 16 (`pgx/v5`, `golang-migrate`) |
| Caching | Redis 7 (`go-redis/v9`) |
| Event Streaming | Apache Kafka 4.2 (KRaft mode, `franz-go`) |
| Observability | Prometheus (`client_golang`), Auto-provisioned Grafana |
| Testing & Load | `go test -race` (in-memory unit + real Postgres concurrency tests), `k6` |
| Delivery & CI | Multi-stage non-root Alpine `Dockerfile`, Docker Compose, GitHub Actions |

---

## Project Structure

```text
campusslots/
├── cmd/
│   ├── api/                 # HTTP server + OutboxPublisher entrypoint (:8080)
│   └── worker/              # Kafka consumer + worker metrics/probes server (:8081)
├── internal/
│   ├── config/              # Typed environment variable loader
│   ├── database/            # pgxpool & fail-fast go-redis client initialization
│   ├── domain/              # Core models & sentinel domain errors
│   ├── handler/             # HTTP handlers, router, metrics/logging/timeout middleware & unit tests
│   ├── kafka/               # franz-go producer & manual-commit retry consumer
│   ├── outbox/              # Background outbox poller & publisher
│   ├── repository/          # PostgreSQL repos, Redis workshop cache & concurrency integration tests
│   ├── service/             # Business logic, cache-aside orchestration & unit tests
│   └── telemetry/           # Structured slog logger & isolated Prometheus registries
├── migrations/              # Ordered SQL up/down migrations & seed.sql
├── observability/
│   ├── prometheus/          # Prometheus scrape config
│   └── grafana/             # Auto-provisioned datasource & 8-panel overview dashboard
├── loadtest/                # k6 read-cache & 200-VU flash-sale contention scripts
├── .github/workflows/ci.yml # Automated gofmt, go vet, Postgres -race tests & Docker builds
├── Dockerfile               # Parameterized multi-stage build (SERVICE=api|worker)
├── docker-compose.yml       # Full 7-service stack + one-shot migrate & kafka-init containers
└── .env.example             # Local development environment template
```

---

## Prerequisites

* **Quickstart (Docker):** [Docker Desktop](https://www.docker.com/products/docker-desktop/) (with Docker Compose v2)
* **Local Go Development & Tests (Optional):** Go `1.27+`
* **Load Testing (Optional):** [`k6`](https://k6.io/docs/get-started/installation/) (`winget install k6 --source winget` on Windows, `brew install k6` on macOS)

---

## Running the Application

### Option 1: One-Command Full Stack (Recommended)

Clone the repository and boot all services (PostgreSQL, auto-migrations, Redis, Kafka, topic initializer, API, Worker, Prometheus, and Grafana):

```bash
git clone [https://github.com/adi-ch1234/campusslots.git](https://github.com/adi-ch1234/campusslots.git)
cd campusslots
cp .env.example .env
docker compose up -d --build
```

Verify that init containers exited cleanly and runtime containers are healthy:

```bash
docker compose ps
```

Expected status:
* `campusslots-migrate` & `campusslots-kafka-init` → `Exited (0)`
* `campusslots-postgres`, `campusslots-redis`, `campusslots-kafka`, `campusslots-api`, `campusslots-worker` → `Up (healthy)`
* `campusslots-prometheus`, `campusslots-grafana` → `Up`

#### Service Endpoints

| Service | URL | Credentials / Notes |
| :--- | :--- | :--- |
| API Liveness & Readiness | `http://localhost:8080/healthz`, `http://localhost:8080/readyz` | `/readyz` pings PostgreSQL (`200` or `503`) |
| API Prometheus Metrics | `http://localhost:8080/metrics` | `campusslots_http_*`, `cache_*`, `outbox_*` |
| Worker Probes & Metrics | `http://localhost:8081/healthz`, `/readyz`, `/metrics` | `campusslots_worker_*` |
| Prometheus Targets UI | `http://localhost:9090/targets` | Both `api:8080` & `worker:8081` should be `UP` |
| Grafana Dashboard | `http://localhost:3000` | Login: `admin` / `admin` → **Dashboards → CampusSlots** |

#### Useful Docker Commands

```bash
# Follow live structured JSON logs from API and Worker
docker compose logs -f api worker

# Stop all containers (preserves Postgres/Grafana volumes)
docker compose down

# Full clean-slate reset (stops containers and wipes all data volumes)
docker compose down -v
```

---

### Option 2: Local Go Development (Infra in Docker, Go on Host)

If you want to iterate on Go code directly with `go run`:

1. **Create `.env` from the template:**
   ```bash
   cp .env.example .env
   ```

2. **Start only the infrastructure services (plus migrations & Kafka topic setup):**
   ```bash
   docker compose up -d postgres redis kafka migrate kafka-init
   ```
   *(If containerized `api` and `worker` are already running, stop them first with `docker compose stop api worker` so ports `:8080` and `:8081` are free.)*

3. **Run the API and Worker in two separate terminals:**
   ```bash
   # Terminal 1
   go run ./cmd/api

   # Terminal 2
   go run ./cmd/worker
   ```

> **Note for Prometheus in Local Dev Mode:** `observability/prometheus/prometheus.yml` defaults to Docker network targets (`api:8080` and `worker:8081`). When running Go on your host while Prometheus runs in Docker, update targets in `prometheus.yml` to `host.docker.internal:8080` and `host.docker.internal:8081`, then run `docker compose restart prometheus`.

---

## Using the Application (Step-by-Step Walkthrough)

### API Reference

| Method | Endpoint | Headers | Description |
| :--- | :--- | :--- | :--- |
| `GET` | `/healthz` | — | Liveness check (`200 OK`) |
| `GET` | `/readyz` | — | Readiness check (verifies PostgreSQL connectivity; `200` or `503`) |
| `GET` | `/metrics` | — | Prometheus metrics scrape endpoint |
| `POST` | `/v1/workshops` | `Content-Type: application/json` | Create a new workshop |
| `GET` | `/v1/workshops` | — | List workshops (Redis cache-aside) |
| `GET` | `/v1/workshops/{id}` | — | Get workshop details (Redis cache-aside) |
| `POST` | `/v1/registrations` | `Content-Type: application/json`, `Idempotency-Key` *(optional)* | Book a seat (`201` created/idempotent replay, `409` full/duplicate/conflict) |
| `GET` | `/v1/students/{id}/registrations` | — | List all registrations (active and cancelled) for a student |
| `DELETE` | `/v1/registrations/{id}` | — | Cancel a registration and restore seat idempotently |

---

### End-to-End Walkthrough (`curl`)

#### 1. Verify API Liveness & Readiness
```bash
curl -i http://localhost:8080/healthz
curl -i http://localhost:8080/readyz
```

#### 2. Seed Sample Students in PostgreSQL
Registrations enforce a foreign key on `students(id)`. Seed two students:

```bash
docker exec -it campusslots-postgres psql -U campusslots -d campusslots -c \
  "INSERT INTO students (display_name) VALUES ('Alice Sharma'), ('Bob Verma') RETURNING id, display_name;"
```

*(Assume this returns student IDs `1` and `2`.)*

#### 3. Create a Workshop
```bash
curl -s -X POST http://localhost:8080/v1/workshops \
  -H "Content-Type: application/json" \
  -d '{
    "title": "Distributed Systems in Go",
    "location": "Auditorium A",
    "starts_at": "2027-01-15T10:00:00Z",
    "capacity": 2
  }'
```

#### 4. Read Workshops (Triggers Redis Cache Miss → Cache Hit)
```bash
# List all workshops
curl -s http://localhost:8080/v1/workshops

# 1st call: Redis miss -> reads PostgreSQL -> populates Redis
curl -s http://localhost:8080/v1/workshops/1

# 2nd call: Redis cache hit
curl -s http://localhost:8080/v1/workshops/1
```

#### 5. Register a Student (Idempotent Seat Booking)
```bash
curl -i -X POST http://localhost:8080/v1/registrations \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: req-alice-workshop-1" \
  -d '{
    "student_id": 1,
    "workshop_id": 1
  }'
```
Returns **`201 Created`** with the new `registration_id` (e.g., `1`), decrements `available_seats` from `2` to `1`, invalidates the Redis cache for workshop `1`, and writes a `registration.created` outbox event.

#### 6. Verify Idempotent Replay, Student Listing & Conflict Protection
```bash
# Exact retry with the same Idempotency-Key -> returns original registration (no double booking)
curl -i -X POST http://localhost:8080/v1/registrations \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: req-alice-workshop-1" \
  -d '{
    "student_id": 1,
    "workshop_id": 1
  }'

# Reusing the same Idempotency-Key for a DIFFERENT student -> returns 409 Conflict
curl -i -X POST http://localhost:8080/v1/registrations \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: req-alice-workshop-1" \
  -d '{
    "student_id": 2,
    "workshop_id": 1
  }'

# List registrations for student 1
curl -s http://localhost:8080/v1/students/1/registrations
```

#### 7. Verify Asynchronous Outbox → Kafka → Worker Delivery
Within ~1 second, `OutboxPublisher` publishes to Kafka and `cmd/worker` commits the notification atomically:

```bash
docker exec -it campusslots-postgres psql -U campusslots -d campusslots -c \
  "SELECT id, event_type, status, published_at FROM outbox_events ORDER BY id DESC LIMIT 5;"

docker exec -it campusslots-postgres psql -U campusslots -d campusslots -c \
  "SELECT id, registration_id, workshop_id, student_id, event_type, created_at FROM notification_logs ORDER BY id DESC LIMIT 5;"
```

#### 8. Cancel a Registration (Restores Seat & Emits `registration.cancelled`)
```bash
curl -i -X DELETE http://localhost:8080/v1/registrations/1
```
Repeating the `DELETE` call is idempotent—`available_seats` is never double-incremented and no duplicate cancellation event is emitted.

---

## Observability & Resilience Verification

Open **Grafana** at `http://localhost:3000` (`admin` / `admin`) → **Dashboards → CampusSlots → CampusSlots - System Overview** (set range to `Last 5 minutes` and refresh to `5s`).

The dashboard tracks 8 live panels:
1. **HTTP Request Rate (RPS)** by route & status
2. **HTTP Latency (p50 & p95)** by route
3. **Redis Cache Hit Ratio (%)**
4. **Redis Cache Operations/sec** (`hit`, `miss`, `set`, `invalidate`, `error`)
5. **Outbox Pending Backlog** (live gauge)
6. **Outbox Published vs. Failures/sec**
7. **Worker Events/sec by Outcome** (`processed`, `duplicate`, `poison_pill`, `error`)
8. **Worker Event Processing Latency (p95)**

### Live Fault-Tolerance Demos

* **Redis Outage (Fail-Fast Graceful Fallback):**
  ```bash
  docker compose stop redis
  curl -i http://localhost:8080/v1/workshops/1   # Still returns 200 OK via PostgreSQL
  docker compose start redis
  ```
* **Kafka Outage (Outbox Backlog & Auto-Heal):**
  ```bash
  docker compose stop kafka
  # Send a POST /v1/registrations -> still returns 201 Created
  # Watch Grafana "Outbox Pending Backlog" rise to 1
  docker compose start kafka
  # Within seconds, backlog drains to 0 and worker processes the queued event
  ```

---

## Running Automated Tests

The test suite is split into two tiers:

1. **Tier 1 — Fast In-Memory Unit Tests (`internal/handler`, `internal/service`):** Run offline with fake repositories/caches (zero Docker dependencies).
2. **Tier 2 — PostgreSQL Concurrency & Atomicity Integration Tests (`internal/repository`):** Automatically skip if `TEST_DATABASE_URL` is unset; when set, they spin up concurrent goroutines with starting-gun barriers to prove zero overbooking (50 goroutines × 10 seats), duplicate protection, idempotency replay/conflict, concurrent cancellations, outbox atomicity, and concurrent worker event deduplication.

```bash
# Run Tier 1 unit tests only (no Docker required)
go test -race -count=1 ./...

# Run full suite (Unit + real PostgreSQL concurrency integration tests)
# Bash / macOS / Linux:
TEST_DATABASE_URL="postgres://campusslots:campusslots_dev@127.0.0.1:5432/campusslots?sslmode=disable" \
  go test -race -v -count=1 ./...
```

```powershell
# PowerShell (Windows):
$env:TEST_DATABASE_URL="postgres://campusslots:campusslots_dev@127.0.0.1:5432/campusslots?sslmode=disable"
go test -race -v -count=1 ./...
Remove-Item Env:TEST_DATABASE_URL
```

---

## Load & Contention Benchmarking (`k6`)

Ensure the full stack is running (`docker compose up -d`) and at least one workshop exists before running benchmarks.

### 1. Read-Heavy Cache Benchmark (50 VUs, Redis ON vs. OFF)

```bash
# Baseline with Redis ON
k6 run loadtest/read_workshops.js

# Degraded-mode test with Redis OFF (verifies 0% HTTP errors via Postgres fallback)
docker compose stop redis
k6 run loadtest/read_workshops.js
docker compose start redis
```

### 2. Flash-Sale Write Contention (200 Concurrent Students × 20 Seats)

1. **Seed 200 synthetic load-test students:**
   ```bash
   docker exec -it campusslots-postgres psql -U campusslots -d campusslots -c \
     "INSERT INTO students (display_name)
      SELECT 'k6_student_' || g FROM generate_series(1, 200) AS g
      WHERE NOT EXISTS (SELECT 1 FROM students WHERE display_name = 'k6_student_' || g);"
   ```

2. **Collect their IDs and fire the 200-VU burst:**
   ```bash
   # Bash / macOS / Linux:
   STUDENT_IDS=$(docker exec campusslots-postgres psql -U campusslots -d campusslots -t -A -c \
     "SELECT string_agg(id::text, ',') FROM (SELECT id FROM students WHERE display_name LIKE 'k6_student_%' ORDER BY id LIMIT 200) s;")
   k6 run -e STUDENT_IDS="$STUDENT_IDS" -e CAPACITY=20 loadtest/booking_contention.js
   ```
   ```powershell
   # PowerShell (Windows):
   $STUDENT_IDS = (docker exec campusslots-postgres psql -U campusslots -d campusslots -t -A -c "SELECT string_agg(id::text, ',') FROM (SELECT id FROM students WHERE display_name LIKE 'k6_student_%' ORDER BY id LIMIT 200) s;").Trim()
   k6 run -e STUDENT_IDS="$STUDENT_IDS" -e CAPACITY=20 loadtest/booking_contention.js
   ```

3. **Verify End-to-End SQL & Kafka Invariants** (replace `<WID>` with the workshop ID logged by `k6`):
   ```bash
   docker exec -it campusslots-postgres psql -U campusslots -d campusslots -c "
   SELECT 'workshop_seats' AS check_name, capacity, available_seats FROM workshops WHERE id = <WID>;
   SELECT 'active_registrations' AS check_name, COUNT(*) FROM registrations WHERE workshop_id = <WID> AND status = 'ACTIVE';
   SELECT 'outbox_published' AS check_name, COUNT(*) FROM outbox_events WHERE aggregate_id IN (SELECT id FROM registrations WHERE workshop_id = <WID>) AND status = 'PUBLISHED';
   SELECT 'worker_notifications' AS check_name, COUNT(*) FROM notification_logs WHERE workshop_id = <WID>;
   "
   ```
   Expected result: `available_seats = 0`, `active_registrations = 20`, `outbox_published = 20`, `worker_notifications = 20`.

### Benchmark Summary

| Scenario | Concurrency | Throughput | p50 Latency | p95 Latency | Correctness / Errors |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Read-heavy (`GET /v1/workshops`, `GET /v1/workshops/{id}`, Redis ON) | 50 VUs | 491.8 req/s | 3.17 ms | 6.82 ms | 0.00% errors (22,357 reqs), 100% checks passed |
| Read-heavy (`GET /v1/workshops`, `GET /v1/workshops/{id}`, Redis OFF) | 50 VUs | 495.1 req/s | 3.43 ms | 7.28 ms | 0.00% errors (22,285 reqs, graceful PostgreSQL fallback) |
| Flash-sale contention (`POST /v1/registrations`, 20 seats) | 200 VUs | 717.9 req/s | 218.09 ms | 232.66 ms | **20× `201`**, **180× `409`**, **0% overbooking**, 20/20 worker notifications |

---

## Configuration Reference

| Variable | Default (`.env.example`) | Description |
| :--- | :--- | :--- |
| `APP_ENV` | `development` | Environment mode (`development` or `production`; switches `slog` format) |
| `LOG_LEVEL` | `INFO` | Minimum log level (`DEBUG`, `INFO`, `WARN`, `ERROR`) |
| `HTTP_ADDR` | `:8080` | Listen address for `cmd/api` |
| `WORKER_METRICS_ADDR` | `:8081` | Listen address for `cmd/worker` `/metrics`, `/healthz`, and `/readyz` |
| `REQUEST_TIMEOUT` | `5s` | Per-request context deadline enforced by HTTP middleware |
| `DATABASE_URL` | `postgres://...` | PostgreSQL connection string |
| `REDIS_ADDR` | `127.0.0.1:6379` | Redis server address (`redis:6379` inside Docker) |
| `KAFKA_BROKERS` | `127.0.0.1:9092` | Comma-separated Kafka brokers (`kafka:19092` inside Docker) |
| `KAFKA_REGISTRATION_TOPIC` | `registration.events` | Kafka topic for registration lifecycle events |
| `KAFKA_CONSUMER_GROUP` | `campusslots-notification-worker` | Kafka consumer group ID for `cmd/worker` |
| `OUTBOX_POLL_INTERVAL` | `1s` | Polling cadence for `OutboxPublisher` |
| `OUTBOX_BATCH_SIZE` | `50` | Max pending outbox events fetched per poll tick |
| `TEST_DATABASE_URL` | *(unset)* | PostgreSQL URL to enable Tier 2 repository integration tests |

---

## CI/CD Pipeline

Every push and pull request to `main` triggers `.github/workflows/ci.yml`:
1. **`test` job:** Verifies `gofmt` formatting, runs `go vet ./...`, boots a PostgreSQL 16 service container, applies all `./migrations` via `migrate/migrate`, and executes `go test -race -v -count=1 ./...`.
2. **`docker-build` job:** Verifies both multi-stage Docker targets (`SERVICE=api` and `SERVICE=worker`) compile cleanly.