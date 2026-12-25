# CampusSlots

[![CI](https://github.com/adi-ch1234/campusslots/actions/workflows/ci.yml/badge.svg)](https://github.com/adi-ch1234/campusslots/actions/workflows/ci.yml)

A concurrency-safe, event-driven workshop seat-booking backend built in **Go**, designed to guarantee **zero overbooking** under flash-sale contention, **idempotent retries**, **graceful cache degradation**, and **end-to-end observability**.

## Architecture

```text
                      ┌──────────────────────────────────────────────────┐
                      │                 cmd/api (:8080)                  │
                      │                                                  │
Client ──► HTTP Mux ──┼──► WorkshopService ──┬──► Redis (Cache-Aside)    │
          (Metrics,   │                      └──► PostgreSQL             │
           Recovery,  │                                                  │
           Logging,   ├──► RegistrationService ──► PostgreSQL TX         │
           Timeout)   │      (FOR UPDATE row lock + idempotency_keys     │
                      │       + atomic outbox_events insert)             │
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