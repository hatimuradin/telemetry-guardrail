## Services Description

### Ingest & Command (Write side, CQRS)

Endpoints
POST /events — accepts batches of telemetry events (JSON).
Minimal schema per event:
{
  "service_id": "orders-api",
  "ts": "2025-01-01T12:00:00Z",
  "metrics": {"p95_ms": 210, "err_rate": 0.034, "rps": 320},
  "tags": {"region":"us-east-1","version":"v42"}
}
POST /commands/pause with body {"service_id":"...", "reason":"..."}
POST /commands/resume with body {"service_id":"..."}
Behavior
Publish all accepted events to Kafka telemetry.events.
Persist append-only events table (event sourcing).
Ensure idempotency for client retries via event_id (reject duplicate).
Emit Pause/Resume commands to Kafka control.commands.

### Read Model (Query side, CQRS)

Consumes from telemetry.events, projects a read model in Postgres:
service_state(service_id, last_seen, p95_ms, err_rate, rps, status, region, version)
Maintain rolling aggregates for last 1/5/15 minutes.
Endpoints
GET /services — list with paged filters (region, status).
GET /services/{id} — current state + last 100 events.
GET /stats/hot — top 10 services by error rate/p95 in last 5 minutes.

### Policy & Anomaly Engine (AI + Rules)

Consumes telemetry.events.
Scores each event:
Either statistical (z-score over rolling window) or a lightweight autoencoder.
Rules
If err_rate > 0.05 or p95_ms > 500 or anomaly score > threshold for N consecutive windows ⇒publish PAUSEcommand.
If recovered for M windows ⇒ publish RESUME command.
Endpoints
GET /policy/config — view thresholds.
POST /policy/config — update thresholds live without restart.
GET /policy/alerts — recent alerts with reasons.

### Supervisor (Self-Healing & Pause Protocol)

Subscribes to control.commands.
For each PAUSE:
Mark service paused in read model via internal API.
Stop a corresponding Docker container (simulate target microservice) or apply a traffic block (simple Nginx/WAF container rule).
Log action with correlation id.
For each RESUME:
Start container back (or remove block).
Health loop
Poll registered services every 10s. If a container dies unexpectedly, auto-restart with exponential backoff; after K failures in T minutes, escalate to PAUSE with reason flapping.

 ## Architecture Diagram

Following diagram shows the high level architecture of this project.

```mermaid
flowchart TD

    %% Top
    Requests["Requests"] --> APIRouter["API Router<br/>Nginx (reverse proxy)"]

    %% Services
    subgraph Services["Services"]
        Ingest["Ingest"]
        Readmodel["Readmodel"]
        Policy["Policy"]
        Supervisor["Supervisor"]
    end

    APIRouter --> Ingest
    APIRouter --> Readmodel
    APIRouter --> Policy

    %% Event Bus → services interaction
    Ingest --- EventBus["Event Bus (Kafka)"]
    Readmodel --- EventBus
    Policy --- EventBus
    Supervisor --- EventBus

    %% Repositories connected to services directly
    Repos["Read/Write Repositories"]
    Ingest --> Repos
    Readmodel --> Repos
    Policy --> Repos

    %% Redis
    Cache["Cache (Redis)"]
    Policy --> Cache

    %% Mock service
    Mock["Mock Service"]
    Supervisor --> Mock


```