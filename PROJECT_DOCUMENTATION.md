# Multi-Region Property Listing Backend
## End-to-End Project Documentation

**Project Domain:** Backend Development / Cloud Computing  
**Industry Context:** Real Estate  
**Architecture Pattern:** Active-Active Regional Services with Asynchronous Replication and Proxy-Based Failover

---

## 1. Executive Summary

This project implements a resilient, distributed property listing backend across two simulated geographic regions (**US** and **EU**). It demonstrates practical multi-region architecture principles:

- Regional request routing via **NGINX**
- Cross-region event-driven replication via **Kafka**
- Independent regional persistence via **PostgreSQL**
- Concurrency protection via **optimistic locking**
- Retry safety via **idempotency keys**
- Automated startup, health checks, and verification via **Docker Compose** and integration scripts

The system is designed to prioritize **high availability** while maintaining **eventual consistency** under failure and concurrent update conditions.

---

## 2. Objectives and Design Goals

### 2.1 Functional Goals
- Route `/us/*` traffic to US backend and `/eu/*` traffic to EU backend.
- Automatically fail over requests to the healthy peer region if primary backend is unavailable.
- Support property updates with optimistic locking and idempotency guarantees.
- Publish update events to Kafka and replicate updates across regions.
- Expose replication lag visibility to monitor asynchronous consistency behavior.

### 2.2 Non-Functional Goals
- Deterministic startup with health-checked dependencies.
- Region-level fault tolerance and graceful degradation.
- Stateless API services with persistence in PostgreSQL.
- Traceable, testable end-to-end behavior with reproducible scripts.

---

## 3. Technology Stack

| Layer | Technology | Purpose |
|---|---|---|
| Reverse Proxy | NGINX | Path-based routing, failover, access logging |
| API Services | FastAPI (Python) | Property read/update APIs, idempotency, optimistic locking |
| Messaging | Apache Kafka + Zookeeper | Asynchronous cross-region event replication |
| Databases | PostgreSQL (db-us, db-eu) | Regional persistence and idempotency storage |
| Orchestration | Docker Compose | Multi-service runtime, dependency wiring, health checks |
| Testing | Python integration tests + shell failover script | Functional and resilience verification |

---

## 4. High-Level Architecture

```mermaid
flowchart LR
    C[Clients] --> N[NGINX Reverse Proxy :8080]

    N -->|/us/*| BUS[backend-us]
    N -->|/eu/*| BEU[backend-eu]

    BUS --> DBUS[(db-us : PostgreSQL)]
    BEU --> DBEU[(db-eu : PostgreSQL)]

    BUS <-->|publish/consume| K[(Kafka topic: property-updates)]
    BEU <-->|publish/consume| K

    ZK[(Zookeeper)] --- K
```

### 4.1 Regional Routing and Failover Model
- **Primary paths:**
  - `/us/*` -> `backend-us`
  - `/eu/*` -> `backend-eu`
- **Fallback paths (automatic):**
  - if `backend-us` is unavailable -> `/us/*` routes to `backend-eu`
  - if `backend-eu` is unavailable -> `/eu/*` routes to `backend-us`

---

## 5. Deployment Topology (Docker Compose)

```mermaid
flowchart TB
    subgraph Runtime[Docker Compose Runtime]
        NGINX[nginx_proxy]
        ZK[zookeeper]
        KAFKA[kafka]
        BUS[backend-us]
        BEU[backend-eu]
        DBUS[db-us]
        DBEU[db-eu]
    end

    NGINX --> BUS
    NGINX --> BEU

    BUS --> DBUS
    BEU --> DBEU

    BUS --> KAFKA
    BEU --> KAFKA

    ZK --- KAFKA
```

### 5.1 Service Roles
- `nginx_proxy`: global ingress and failover decision point
- `backend-us`, `backend-eu`: region-specific API + Kafka producer/consumer
- `db-us`, `db-eu`: region-local data stores with independent lifecycle
- `kafka`, `zookeeper`: event backbone for eventual cross-region convergence

---

## 6. Module Design

### 6.1 Backend Modules

| Module | Responsibility |
|---|---|
| `app.py` | API endpoints (`/health`, `/properties/{id}`, `PUT`, `/replication-lag`) |
| `database.py` | DB access patterns: read, versioned update, replication upsert, idempotency store |
| `kafka_manager.py` | Kafka producer/consumer lifecycle, event publication, lag tracking |
| `config.py` | Environment-driven runtime settings |
| `main.py` | Service entry point |

### 6.2 NGINX Module
- Upstream pools for US and EU backends
- Primary-backup behavior for regional failover
- Custom access log format including `upstream_response_time`

### 6.3 Seeds Module
- `init.sql`: schema and indexes
- `seed_data.sql`: automated initial dataset population (>=1000 rows)

### 6.4 Tests Module
- `integration_tests.py`: optimistic locking, idempotency, version mismatch scenarios
- `demonstrate_failover.sh`: scripted failover walkthrough

---

## 7. Data Model

### 7.1 Core Table: `properties`

| Column | Type | Constraints | Purpose |
|---|---|---|---|
| `id` | BIGINT | PK | Unique property identifier |
| `price` | DECIMAL | NOT NULL | Property price |
| `bedrooms` | INTEGER | nullable | Bedrooms count |
| `bathrooms` | INTEGER | nullable | Bathrooms count |
| `region_origin` | VARCHAR(2) | NOT NULL | Originating region (`us`/`eu`) |
| `version` | INTEGER | NOT NULL DEFAULT 1 | Optimistic locking version |
| `updated_at` | TIMESTAMP | NOT NULL DEFAULT NOW() | Last update timestamp |

### 7.2 Idempotency Table: `request_ids`

| Column | Type | Constraints | Purpose |
|---|---|---|---|
| `request_id` | VARCHAR | PK | Client-supplied idempotency key |
| `response_data` | JSONB | NOT NULL | Stored result metadata |
| `created_at` | TIMESTAMP | DEFAULT NOW() | Retention and auditing |

### 7.3 ER Diagram

```mermaid
erDiagram
    PROPERTIES {
        bigint id PK
        decimal price
        int bedrooms
        int bathrooms
        varchar region_origin
        int version
        timestamp updated_at
    }

    REQUEST_IDS {
        varchar request_id PK
        jsonb response_data
        timestamp created_at
    }
```

---

## 8. Request Processing Workflows

## 8.1 Property Update (Optimistic Lock + Idempotency + Kafka)

```mermaid
sequenceDiagram
    autonumber
    participant Client
    participant NGINX
    participant API as Regional Backend
    participant DB as Regional DB
    participant Kafka
    participant Peer as Peer Backend
    participant PeerDB as Peer DB

    Client->>NGINX: PUT /us/properties/{id}\nX-Request-ID + {price, version}
    NGINX->>API: Forward request

    API->>DB: Check request_id exists?
    alt Duplicate request_id
        API-->>Client: 422 Unprocessable Entity
    else New request_id
        API->>DB: UPDATE ... WHERE id=? AND version=?
        alt Version mismatch
            API-->>Client: 409 Conflict
        else Success
            API->>DB: Store request_id
            API->>Kafka: Publish property-updates event
            API-->>Client: 200 OK (version incremented)
            Kafka->>Peer: Consume event from other region
            Peer->>PeerDB: Version-aware upsert
        end
    end
```

## 8.2 Read/Health Routing Workflow

```mermaid
flowchart TD
    A[Incoming request] --> B{Path prefix}
    B -->|/us/*| C[US upstream primary]
    B -->|/eu/*| D[EU upstream primary]

    C --> E{Primary healthy?}
    D --> F{Primary healthy?}

    E -->|Yes| G[Route to backend-us]
    E -->|No| H[Route to backend-eu backup]

    F -->|Yes| I[Route to backend-eu]
    F -->|No| J[Route to backend-us backup]
```

---

## 9. Consistency and Reliability Strategy

### 9.1 Optimistic Locking
- `version` is required on update.
- Update succeeds only if submitted version equals current row version.
- Conflicts return `409`, preventing lost updates under concurrent writes.

### 9.2 Idempotency
- Uses `X-Request-ID` persisted in `request_ids`.
- Repeated request IDs are rejected with `422`.
- Protects against duplicate writes from client/network retries.

### 9.3 Eventual Consistency
- Writes are local-first (low-latency local commit).
- Cross-region propagation is asynchronous via Kafka topic `property-updates`.
- Temporary divergence is expected; eventual convergence is enforced by version-aware replication logic.

### 9.4 Replication Lag Visibility
- Endpoint `GET /:region/replication-lag` reports seconds since last consumed replicated message.
- Supports observability and consistency-aware client behavior.

---

## 10. NGINX Design Considerations

### 10.1 Routing and Failover
- Explicit upstream pools per region.
- Failover enabled with `proxy_next_upstream` conditions.
- Backup server strategy enables continuity during regional backend outage.

### 10.2 Logging
- Custom format includes request metadata and `upstream_response_time`.
- Logs are stream-oriented for containerized diagnostics (`docker logs nginx_proxy`).

### 10.3 Tradeoff
- Availability is prioritized during failures, but fallback region may serve stale data until replication catches up.

---

## 11. Security and Configuration

- Runtime configuration is environment-driven (`.env.example`).
- No hardcoded runtime credentials in source logic.
- Service isolation through container networking.
- Parameterized SQL usage in backend database operations.

---

## 12. Validation and Test Coverage

### 12.1 Implemented Verification Scope
- Service startup and health checks
- Schema and seed validation (>=1000 rows each region)
- Routing and failover behavior
- Update path with DB verification
- Kafka publication and cross-region consumption
- Replication lag endpoint
- Optimistic locking conflict behavior
- Idempotency duplicate rejection
- NGINX access log format validation

### 12.2 Test Assets
- `tests/integration_tests.py`
- `tests/demonstrate_failover.sh`

---

## 13. API Contract Summary

### 13.1 Endpoints
- `GET /{region}/health`
- `GET /{region}/properties/{id}`
- `PUT /{region}/properties/{id}`
- `GET /{region}/replication-lag`

### 13.2 Update Request
```json
{
  "price": 500000.00,
  "version": 1
}
```

### 13.3 Key Response Semantics
- `200 OK`: successful update, version incremented
- `409 Conflict`: optimistic lock conflict (stale version)
- `422 Unprocessable Entity`: duplicate `X-Request-ID`

---

## 14. Scalability Roadmap

### 14.1 Horizontal API Scaling
- Add multiple backend instances per region behind NGINX upstream groups.
- Introduce autoscaling based on CPU/RPS/latency metrics.

### 14.2 Kafka Scaling
- Increase topic partitions for higher event throughput.
- Expand broker count and replication factor for stronger durability and fault tolerance.

### 14.3 Database Scaling
- Add read replicas for read-heavy workloads.
- Consider partitioning/sharding strategies for large datasets.

### 14.4 Ingress Evolution
- Geo-aware routing policy (DNS or edge load balancer) to route users to nearest healthy region.

---

## 15. Operational Runbook (Condensed)

### Start
```bash
docker compose up --build -d
docker compose ps
```

### Stop
```bash
docker compose down
docker compose down -v
```

### Observe
```bash
docker logs nginx_proxy --tail 50
docker logs backend-us --tail 50
docker logs backend-eu --tail 50
```

---

## 16. Conclusion

This implementation provides a practical and demonstrable multi-region backend architecture with clear resilience patterns:

- **Regional availability** through proxy-level failover
- **Concurrency safety** via optimistic locking
- **Retry safety** through idempotency keys
- **Cross-region synchronization** with asynchronous Kafka replication
- **Operational transparency** through replication lag and proxy timing logs

The system is suitable as a strong academic/professional demonstration of distributed backend design, with a clear path for scaling toward production-grade deployments.
