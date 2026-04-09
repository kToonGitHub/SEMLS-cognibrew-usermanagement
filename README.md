# SWARCH – User Management Service

This Docker Compose stack deploys the **User Management Service** (two instances), a **PostgreSQL** database, a **schema initializer** (`db-init`), and a **PgBouncer** connection pooler. It exposes **REST** and **gRPC** endpoints and integrates with **RabbitMQ** via the `AMQP_URL` setting.

---

## Services & Ports

| Service                    | Purpose                                   | Ports (Host → Container)                   |
|----------------------------|-------------------------------------------|--------------------------------------------|
| `swarch-usermanagement-1`  | User service instance #1 (REST/gRPC)      | `5001:5001` (REST), `50051:50051` (gRPC)   |
| `swarch-usermanagement-2`  | User service instance #2 (REST/gRPC)      | `5002:5001` (REST), `50052:50051` (gRPC)   |
| `postgres`                 | Primary database                          | `5433:5432`                                |
| `db-init`                  | One-time DB schema/data initializer       | —                                          |
| `pgbouncer`                | PostgreSQL connection pooler              | `6432:6432`                                |

> **Network:** All services run on the external Docker network `swarch-project`.

> **Volumes:**  
> - `postgres_data` → persists PostgreSQL data

---

## Prerequisites

1. **External network**  
   Ensure `swarch-project` exists (if not, create it once):
```bash
docker network create swarch-project
```

2. **PgBouncer config files** (mounted by the `pgbouncer` service):
   - `./pgbouncer.ini` → PgBouncer configuration
   - `./userlist.txt` → user credentials for PgBouncer

---

## Environment configuration (highlights)

### JWT / Auth
- `JWT_SECRET_KEY` *(long secret string)*  
- `JWT_ISSUER`, `JWT_AUDIENCE`, `JWT_ALGORITHMS` (e.g., `HS256`)  
- `JWT_ACCESS_TTL_MINUTES` (e.g., `120`)

### Database (via PgBouncer)
- `DB_HOST=pgbouncer`
- `DB_PORT=6432`
- `DB_USER=swarch`, `DB_PASSWORD=swarch2025`
- `DB_DATABASE=swarch_project`

### ID encoding
- `ENCODE_ID_KEY`, `ENCODE_ID_IV`

### Service ports
- `REST_PORT=5001`
- `GRPC_PORT=50051`
- `GRPC_MAX_WORKERS=10`

### RabbitMQ / AMQP
- `AMQP_URL=amqp://guest:guest@rabbitmq:5672/`
- `RMQ_EXCHANGE=user.events`, `COMMANDS_EXCHANGE=user.commands`
- `OUTBOX_BATCH=100`, `OUTBOX_POLL_MS=30000`
- `REPUBLISH_RK=user.republish`, `REPUBLISH_Q=user.republish.q`
- `PREFETCH=1`

---

## Health checks

Each user service instance exposes a REST health endpoint:
```bash
curl -f http://localhost:5001/health      # instance #1
curl -f http://localhost:5002/health      # instance #2
```

---

## How to run

### Build (local images present: user services & db-init)
```bash
docker compose build --no-cache
```

### Start (create/update containers)
```bash
docker compose up -d --force-recreate
```

### Stop containers (keep them created)
```bash
docker compose stop
```

### Restart containers (without rebuilding)
```bash
docker compose start
```

### Remove containers (preserves volumes unless `-v`)
```bash
docker compose down
```

---

## Quick verification

```bash
curl -f http://localhost:5001/health && echo "UM #1 OK"
curl -f http://localhost:5002/health && echo "UM #2 OK"
```

---

## Integration with Kong

- Register targets using **service DNS names** on `swarch-project` network:
  - `swarch-usermanagement-1:5001` (REST)
  - `swarch-usermanagement-2:5001` (REST)
  - `swarch-usermanagement-1:50051` / `swarch-usermanagement-2:50051` (gRPC)
- Create Kong **Service** and **Route** for REST and/or gRPC traffic.

---

## Troubleshooting

- Check logs:
```bash
docker logs swarch-usermanagement-1 --tail=200
docker logs swarch-usermanagement-2 --tail=200
```
- Verify PgBouncer and DB connectivity.
- Ensure RabbitMQ is reachable at `rabbitmq:5672`.

---

## License
Internal project documentation.
