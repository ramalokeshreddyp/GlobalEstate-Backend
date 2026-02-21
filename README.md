# Multi-Region Property Listing Backend

This project implements a distributed property listing backend with two regions (`us`, `eu`) using NGINX, PostgreSQL, and Kafka.

## Stack
- NGINX reverse proxy with path-based routing and failover
- FastAPI backend services (`backend-us`, `backend-eu`)
- PostgreSQL (`db-us`, `db-eu`) with automated seeding
- Kafka + Zookeeper for asynchronous cross-region replication
- Docker Compose for full orchestration

## Architecture

### 1) Deployment Architecture
```text
                 Clients
                    |
             http://localhost:8080
                    |
                [ NGINX ]
                /      \
          /us/*         \ /eu/*
             |             |
      [ backend-us ]   [ backend-eu ]
             |             |
         [ db-us ]      [ db-eu ]

   [ backend-us ] <--> Kafka topic: property-updates <--> [ backend-eu ]
                       (via broker kafka + zookeeper)
```

### 2) Write + Replication Flow
```text
1) Client -> PUT /us/properties/{id} (price, version, X-Request-ID)
2) backend-us:
   - checks idempotency (request_ids)
   - applies optimistic locking update in db-us
   - publishes updated property event to property-updates
3) backend-eu consumer reads event (region_origin='us')
4) backend-eu applies version-aware upsert into db-eu
5) /eu/replication-lag reports time since last consumed event
```

### 3) Failover Behavior
- Primary routing:
  - `/us/*` -> `backend-us`
  - `/eu/*` -> `backend-eu`
- Automatic fallback:
  - if `backend-us` is down, `/us/*` -> `backend-eu`
  - if `backend-eu` is down, `/eu/*` -> `backend-us`

## Required Artifacts
- `docker-compose.yml`
- `backend/Dockerfile`
- `.env.example`
- `nginx/nginx.conf`
- `backend/` source code
- `seeds/` SQL schema + seed data
- `tests/` integration tests + `demonstrate_failover.sh`
- `README.md`

## Run
```bash
docker compose up --build -d
docker compose ps
```

## Environment Variables
Set via `.env.example` (and optionally `.env`):
- `POSTGRES_USER`
- `POSTGRES_PASSWORD`
- `POSTGRES_DB_US`
- `POSTGRES_DB_EU`
- `KAFKA_BROKER`
- `KAFKA_TOPIC`

## API
All calls go through NGINX at `http://localhost:8080`.

### Health
- `GET /us/health`
- `GET /eu/health`

### Get Property
- `GET /us/properties/{id}`
- `GET /eu/properties/{id}`

### Update Property (optimistic locking)
- `PUT /us/properties/{id}`
- `PUT /eu/properties/{id}`

Request body:
```json
{
  "price": 500000.00,
  "version": 1
}
```

Success response (200):
```json
{
  "id": 123,
  "price": 500000.0,
  "bedrooms": 3,
  "bathrooms": 2,
  "region_origin": "us",
  "version": 2,
  "updated_at": "2026-02-21T00:34:49.045084"
}
```

### Replication Lag
- `GET /us/replication-lag`
- `GET /eu/replication-lag`

Response:
```json
{
  "lag_seconds": 2.5
}
```

## Core Behaviors

### Optimistic Locking
- Update succeeds only when request `version` matches current DB version.
- On mismatch, API returns `409 Conflict`.

Client conflict handling:
1. Re-fetch latest property state.
2. Re-apply desired change.
3. Retry with current version.

### Idempotency
- `X-Request-ID` is stored in `request_ids` table.
- First request is processed normally.
- Repeated request with same `X-Request-ID` returns `422 Unprocessable Entity`.

### Kafka Publication and Replication
- Successful local updates publish to topic `property-updates`.
- Message contains full record state (`id`, `price`, `bedrooms`, `bathrooms`, `region_origin`, `version`, `updated_at`).
- Each region consumes updates from the other region and applies them using version-aware upsert logic.

## Verification Commands

### 1) Services + Healthchecks
```bash
docker compose up -d
docker compose ps
```

### 2) DB Schema + 1000+ Rows per Region
```bash
docker exec db-us psql -U propertyuser -d property_us -c "\\d+ properties"
docker exec db-eu psql -U propertyuser -d property_eu -c "\\d+ properties"
docker exec db-us psql -U propertyuser -d property_us -c "SELECT COUNT(*) FROM properties;"
docker exec db-eu psql -U propertyuser -d property_eu -c "SELECT COUNT(*) FROM properties;"
```

### 3) NGINX Routing
```bash
curl -I http://localhost:8080/us/health
curl -I http://localhost:8080/eu/health
docker logs backend-us --tail 20
docker logs backend-eu --tail 20
```

### 4) Failover
```bash
bash tests/demonstrate_failover.sh
```

### 5) PUT Update + DB Validation
```bash
curl -X PUT http://localhost:8080/us/properties/1 \
  -H "Content-Type: application/json" \
  -d '{"price": 500000.00, "version": 1}'

docker exec db-us psql -U propertyuser -d property_us \
  -c "SELECT id, price, version, updated_at FROM properties WHERE id = 1;"
```

### 6) Kafka Event Validation
```bash
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic property-updates \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 10000
```

### 7) Cross-Region Replication Validation
```bash
curl -X PUT http://localhost:8080/us/properties/2 \
  -H "Content-Type: application/json" \
  -d '{"price": 510000.00, "version": 1}'

sleep 5

docker exec db-eu psql -U propertyuser -d property_eu \
  -c "SELECT id, price, version FROM properties WHERE id = 2;"
```

### 8) Replication Lag
```bash
curl http://localhost:8080/eu/replication-lag
```

### 9) Idempotency Validation
```bash
REQUEST_ID=$(uuidgen)
curl -X PUT http://localhost:8080/us/properties/4 \
  -H "Content-Type: application/json" \
  -H "X-Request-ID: $REQUEST_ID" \
  -d '{"price": 520000.00, "version": 1}'

curl -X PUT http://localhost:8080/us/properties/4 \
  -H "Content-Type: application/json" \
  -H "X-Request-ID: $REQUEST_ID" \
  -d '{"price": 520000.00, "version": 1}'
```

### 10) NGINX Log Format
```bash
curl http://localhost:8080/us/health
docker logs nginx_proxy --tail 10
```
Verify log lines include `upstream_response_time=...`.

### 11) Integration Tests
```bash
python tests/integration_tests.py
```

## Stop
```bash
docker compose down
docker compose down -v
```
