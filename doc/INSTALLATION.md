# Installation Guide

This guide covers installation on a laptop for development, full deployment on a laptop or server with Docker Compose, production hardening, upgrades, backups, and air-gapped installation.

## 1. What gets installed

The deployment consists of:

```text
SQS SDK / AWS CLI
       |
       | HTTP, SQS-compatible AWS JSON API
       v
postgres-queue service  --->  PostgreSQL
```

- A Python service exposing an SQS-compatible API.
- A PostgreSQL database holding queues and messages.
- No message broker, Redis instance, or external cloud dependency.

There are two Compose files:

| File | Purpose |
| --- | --- |
| `compose.dev.yaml` | PostgreSQL only, for running the Python service on the host with `uv`. Used by local development and tests. |
| `compose.yaml` | Full deployment stack: PostgreSQL, a one-shot migration service, and the queue service. |

The files use different Compose project names, so the development database and deployment stack do not collide.

## 2. Choose an installation path

| Situation | Follow |
| --- | --- |
| Contributing or modifying the service on a laptop | [Path A: local development](#path-a-local-development-with-uv) |
| Running the complete stack on a laptop | [Path B: Compose deployment](#path-b-compose-deployment-on-a-laptop-or-server) |
| Running on a server | [Path B](#path-b-compose-deployment-on-a-laptop-or-server), then [Production notes](#5-production-notes) |
| Server has no internet access | [Air-gapped installation](#8-air-gapped-installation) |

## 3. Prerequisites

### Local development

- Python 3.14 or newer.
- [uv](https://docs.astral.sh/uv/).
- Docker with Docker Compose v2.
- Git if you are cloning the repository.

### Container deployment

- A Linux server (or laptop) with Docker Engine and Docker Compose v2.
- Outbound access to Docker Hub and `ghcr.io` if building the image on this machine. Air-gapped machines use the image-transfer procedure instead.
- A host port for the service, `8000` by default.
- Persistent disk space for the PostgreSQL volume.
- A correct system clock. SigV4 requests are rejected when the client and server clocks differ by more than `PQ_AUTH_CLOCK_SKEW_SECONDS` (300 seconds by default). Enable NTP/chrony on the server.

Only the queue service port needs to be reachable by clients. PostgreSQL is not published to the host by `compose.yaml`.

## 4. Prepare the environment file

Both the deployment stack and host-based development read a `.env` file from the project directory. Start from the example:

```bash
cp .env.example .env
chmod 600 .env
```

Edit `.env` and set real values. The important settings are:

| Variable | Required | Meaning |
| --- | --- | --- |
| `POSTGRES_USER` | No, default `postgres` | PostgreSQL user created by the container. |
| `POSTGRES_PASSWORD` | Yes | PostgreSQL password. Use only URL-safe characters such as letters, digits, `-`, `_`, and `.` because Compose inserts this value directly into `PQ_DATABASE_URL`. |
| `POSTGRES_DB` | No, default `postgres_queue` | PostgreSQL database name. |
| `PQ_PUBLIC_URL` | Yes in practice | The exact base URL clients use in their SQS SDK `endpoint_url`. Queue URLs returned by the API are built from it. Do not add a trailing slash. |
| `PQ_CREDENTIALS` | Yes | JSON list of SigV4 credentials, for example `[{"access_key_id":"local","secret_access_key":"..."}]`. Keep the JSON on one line. |
| `PQ_REGION` | No, default `local` | Region used by SigV4 and in queue ARNs. |
| `PQ_ACCOUNT_ID` | No, default `000000000000` | Synthetic 12-digit account ID used in queue URLs and ARNs. |
| `PQ_BIND_IP` | No, default `127.0.0.1` | Host interface where Compose publishes the queue port. Use `127.0.0.1` with a local reverse proxy, or `0.0.0.0` for direct network access behind a firewall. |
| `PQ_HTTP_PORT` | No, default `8000` | Host port published by Compose. |
| `PQ_IMAGE` | No, default `postgres-queue:0.1.0` | Queue image name and tag used by the Compose stack. |
| `PQ_ADMIN_ENABLED` | No, default `false` | Enable the optional read-only queue health dashboard at `/admin`. |
| `PQ_ADMIN_TOKEN` | Required if dashboard enabled | HTTP Basic password for dashboard user `admin`. |

Generate a secret for each access key instead of using the example value:

```bash
openssl rand -hex 24
```

Example `.env` values for a local full-stack installation:

```dotenv
POSTGRES_USER=postgres
POSTGRES_PASSWORD=a-long-url-safe-database-password
POSTGRES_DB=postgres_queue

PQ_IMAGE=postgres-queue:0.1.0
PQ_BIND_IP=127.0.0.1
PQ_HTTP_PORT=8000

PQ_PUBLIC_URL=http://127.0.0.1:8000
PQ_REGION=local
PQ_ACCOUNT_ID=000000000000
PQ_CREDENTIALS='[{"access_key_id":"local","secret_access_key":"a-long-random-client-secret"}]'

# Optional read-only queue health dashboard; leave disabled unless needed.
PQ_ADMIN_ENABLED=false
PQ_ADMIN_TOKEN=
```

To enable the read-only queue health dashboard, set `PQ_ADMIN_ENABLED=true` and a long random `PQ_ADMIN_TOKEN`. Then open `http://127.0.0.1:8000/admin` (or the public base URL followed by `/admin`) and sign in with HTTP Basic user `admin` and that token. The same snapshot is available as JSON at `GET /admin/api/overview`.

Keep access keys and secrets stable for clients that already use them. Keep `PQ_REGION` and `PQ_ACCOUNT_ID` stable after queues exist: ARNs and queue URLs contain them.

Changing `PQ_PUBLIC_URL` changes the queue URLs returned by future API calls. Existing clients that stored old queue URLs must be updated as well.

## Path A: local development with uv

Use this path when you are changing the source code. The database runs in Docker; Python runs on the host.

### A1. Start the development database

```bash
docker compose -f compose.dev.yaml up -d postgres
docker compose -f compose.dev.yaml ps
```

The development database uses fixed local credentials (`postgres` / `postgres`), database `postgres_queue`, and publishes port `55432` on `127.0.0.1` only.

### A2. Install Python dependencies

```bash
uv sync
```

### A3. Configure credentials

Create `.env` from the example as described in [Prepare the environment file](#4-prepare-the-environment-file). For local development, `PQ_PUBLIC_URL` should remain `http://127.0.0.1:8000`, and `PQ_CREDENTIALS` can contain a local-only key.

The host service uses the default database URL `postgresql://postgres:postgres@127.0.0.1:55432/postgres_queue`, which matches `compose.dev.yaml`. The `POSTGRES_*` values in `.env` are ignored by the host Python service and do not change the development database password.

Environment variables already exported in your shell take precedence over values in `.env`.

### A4. Apply migrations

```bash
uv run postgres-queue migrate
```

Run migrations before starting a new version of the service.

### A5. Start the service

```bash
uv run postgres-queue serve
```

Check readiness in another terminal:

```bash
curl -fsS http://127.0.0.1:8000/healthz
curl -fsS http://127.0.0.1:8000/readyz
```

Both requests return HTTP 200 when the service and database schema are ready. If the health dashboard is enabled, `GET /admin` (HTTP Basic user `admin`, password `PQ_ADMIN_TOKEN`) shows the queue overview.

### A6. Stop or reset

Stop the service with `Ctrl+C`. Stop the development database while keeping data:

```bash
docker compose -f compose.dev.yaml down
```

Remove the development database and all messages:

```bash
docker compose -f compose.dev.yaml down -v
```

### Running the test suite

With the development database running:

```bash
uv run pytest
```

Tests use a separate `postgres_queue_test` database created on the same server.

## Path B: Compose deployment on a laptop or server

Use this path to run PostgreSQL, migrations, and the queue service together.

### B1. Prepare and validate configuration

From the project directory, create `.env` as described in [Prepare the environment file](#4-prepare-the-environment-file).

Set `PQ_PUBLIC_URL` to the address clients will use:

- Same laptop: `http://127.0.0.1:8000`
- Server accessed by IP: `http://192.0.2.10:8000` and `PQ_BIND_IP=0.0.0.0`
- Server behind a TLS reverse proxy: `https://queue.example.internal` and `PQ_BIND_IP=127.0.0.1`

Validate the resolved Compose configuration without starting containers:

```bash
docker compose config --quiet
```

### B2. Build and start

```bash
docker compose up -d --build
```

What happens:

1. The `postgres` container starts and becomes healthy.
2. The one-shot `migrate` container applies all database migrations and exits with code 0.
3. The `queue` container starts only after migration succeeds.

### B3. Check container status and logs

```bash
docker compose ps -a
```

Expected result:

- `postgres` is running and healthy.
- `migrate` has exited with code 0.
- `queue` is running and healthy.

If `queue` is not running, inspect the logs:

```bash
docker compose logs migrate
docker compose logs queue
```

### B4. Check the service endpoints

```bash
curl -fsS http://127.0.0.1:8000/healthz
curl -fsS http://127.0.0.1:8000/readyz
```

If you changed `PQ_HTTP_PORT`, use that port on the host. If `PQ_BIND_IP=0.0.0.0`, the same checks work locally on `127.0.0.1`.

`/readyz` returns HTTP 503 if PostgreSQL is unavailable or if the database is not at the schema revision expected by the running service.

If the optional health dashboard is enabled (`PQ_ADMIN_ENABLED=true`), verify it with the configured token:

```bash
curl -fsS -u admin:"$PQ_ADMIN_TOKEN" http://127.0.0.1:8000/admin/api/overview
```

The dashboard serves the same information as a browser page at `/admin`.

### B5. Verify an SQS operation

Run this from a client machine that can reach the endpoint and has boto3 (or any SQS-compatible SDK). Use the credentials from `.env`. This boto3 example creates a queue, sends a message, receives it, and removes the test queue:

```bash
export AWS_ACCESS_KEY_ID=local
export AWS_SECRET_ACCESS_KEY='replace-with-the-secret-from-PQ_CREDENTIALS'
export ENDPOINT_URL=http://127.0.0.1:8000
export PQ_REGION=local

uv run --with boto3 python - <<'PY'
import os
import boto3
from botocore.config import Config

sqs = boto3.client(
    "sqs",
    endpoint_url=os.environ["ENDPOINT_URL"],
    region_name=os.environ.get("PQ_REGION", "local"),
    aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
    config=Config(retries={"max_attempts": 0, "mode": "standard"}),
)

queue_url = sqs.create_queue(QueueName="installation-smoke")["QueueUrl"]
sqs.send_message(QueueUrl=queue_url, MessageBody="installation works")
message = sqs.receive_message(QueueUrl=queue_url)["Messages"][0]
print(message["Body"])
sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])
sqs.delete_queue(QueueUrl=queue_url)
PY
```

The `uv run --with boto3` command downloads boto3 when it is not already available. On a server without `uv`, or on an air-gapped client, run the same Python script with a Python environment that already has `boto3`, or use the AWS CLI. `ENDPOINT_URL` must match `PQ_PUBLIC_URL`.

### B6. Stop, restart, and remove

> **Important:** the PostgreSQL data volume survives container removal. `docker compose stop` and `docker compose down` do **not** delete queued messages. Only `docker compose down -v` (or deleting the volume yourself) removes the data.

#### Short pause: stop containers and keep them

```bash
docker compose stop
```

Later, resume the same containers:

```bash
docker compose start
```

Stopped containers, the network, and the data volume are kept. `start` does not apply `.env` changes; run `docker compose up -d` to recreate containers with new settings.

#### Longer pause: remove containers, keep data

Recommended when stopping the stack for days or freeing resources. This removes the containers and network but keeps the PostgreSQL data volume (`postgres-queue_postgres_data`):

```bash
docker compose down
```

Later, start again with:

```bash
docker compose up -d
```

- The new containers reuse the existing data volume and database.
- The one-shot `migrate` container runs again (migrations are safe to rerun) and `queue` starts after it.
- No `--build` is needed unless the code or image changed.
- Your existing queues and messages are still present.

Containers use `restart: unless-stopped`. Run `stop` or `down` explicitly before leaving; otherwise a Docker or machine restart may bring the stack back automatically.

#### Verify after restart

```bash
docker compose ps
curl -fsS http://127.0.0.1:8000/readyz
```

If the dashboard is enabled, existing queues and their message counts are visible again at `/admin`.

#### Remove all data

Remove containers **and delete all queues, messages, and the database volume**:

```bash
docker compose down -v
```

Never use `down -v` for a pause, and do not run `docker volume prune` or delete `postgres-queue_postgres_data` unless you intend to destroy all queue data.

## 5. Production notes

These practices apply to any server deployment, including a single-server Compose installation.

### Network exposure and TLS

By default, `compose.yaml` publishes the queue port only on `127.0.0.1`. Put a reverse proxy on the same host to terminate TLS and forward requests to the service:

```text
client -> HTTPS :443 reverse proxy -> HTTP 127.0.0.1:8000 queue service
```

When using a reverse proxy:

- Set `PQ_BIND_IP=127.0.0.1`.
- Set `PQ_PUBLIC_URL` to the public HTTPS URL, for example `https://queue.example.internal`.
- Configure clients with the same URL as `endpoint_url`.
- Preserve the original `Host` header in the proxy. SigV4 signs the `Host` header; rewriting it breaks authentication.
- Allow request bodies of at least 2 MiB and response read timeouts longer than the maximum 20-second SQS long poll.

Example nginx location block:

```nginx
server {
    listen 443 ssl;
    server_name queue.example.internal;

    # Configure ssl_certificate and ssl_certificate_key here.

    client_max_body_size 3m;

    location / {
        proxy_pass http://127.0.0.1:8000;
        proxy_http_version 1.1;
        proxy_set_header Host $http_host;
        proxy_read_timeout 60s;
        proxy_send_timeout 60s;
    }
}
```

For direct access without a reverse proxy, set `PQ_BIND_IP=0.0.0.0`, set `PQ_PUBLIC_URL` to the server's IP or DNS name, and allow the chosen port through the host firewall. Do not expose PostgreSQL.

The service itself serves plain HTTP; it does not terminate TLS. Do not send SigV4 credentials over an untrusted network without TLS.

### Credentials and host clock

- Every configured credential can use every queue. There are no per-queue ACLs or IAM policies in v1.
- Use strong random secrets and keep `.env` readable only by administrators (`chmod 600 .env`).
- The optional health dashboard is disabled by default. When enabled, set a long random `PQ_ADMIN_TOKEN` and protect `/admin` with TLS through the reverse proxy because HTTP Basic sends the token with every request. The dashboard is read-only and never exposes message bodies, attributes, or receipt handles, but it does reveal queue names, counts, and dead-letter relationships.
- Clients must use the same access key, secret, region, and service name (`sqs`).
- The client and server clocks must agree within the configured skew (300 seconds by default). Run a time synchronization service such as chrony or systemd-timesyncd.
- Revoke a credential by removing it from `PQ_CREDENTIALS` in `.env`, then recreate the queue container:

  ```bash
  docker compose up -d --force-recreate queue
  ```

### Durability and backups

PostgreSQL is the sole store for queues and messages. Back it up independently of the host, preferably on a schedule, and test restores.

Create a logical backup while the service is running:

```bash
mkdir -p backups
docker compose exec -T postgres sh -c \
  'pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" --format=custom' \
  > "backups/postgres-queue-$(date +%Y%m%d-%H%M%S).dump"
```

Restore a backup with the queue service stopped:

```bash
docker compose stop queue
docker compose exec -T postgres sh -c \
  'pg_restore -U "$POSTGRES_USER" -d "$POSTGRES_DB" --clean --if-exists --no-owner' \
  < backups/postgres-queue-YYYYMMDD-HHMMSS.dump
docker compose run --rm migrate
docker compose start queue
curl -fsS http://127.0.0.1:8000/readyz
```

If the backup came from an older application version, run migrations before starting the queue. Backups contain message bodies and attributes; protect them as sensitive data.

A single server is a single point of failure. A queue does not provide host-level high availability. Keep backups off the server and have a recovery procedure.

### Upgrades

1. Back up PostgreSQL.
2. Obtain the new image. If building from source, set the new tag in `PQ_IMAGE` and build it. If using a transferred image, load it first.
3. Run migrations explicitly.
4. Recreate the queue container with the new image.
5. Verify readiness and an SQS smoke test.

```bash
docker compose build
# For a loaded image instead of a local build, skip the build step.

docker compose run --rm migrate
docker compose up -d --no-deps queue
docker compose ps -a
```

`docker compose restart queue` restarts the process but does not rebuild the image or apply migrations. Use `docker compose up -d --build` or the steps above when changing the application.

Migrations are not automatically reversible. To roll back an application version, restore the matching database backup if the newer schema is incompatible; do not assume an older image can run against a newer schema.

### Logs and routine checks

```bash
docker compose logs -f queue
docker compose ps -a
docker compose exec postgres sh -c 'pg_isready -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

Request logs contain the SQS action, status, and duration. Message bodies, attributes, credentials, and receipt handles are not logged.

## 6. Local development tests and verification

The test suite uses PostgreSQL from `compose.dev.yaml`:

```bash
docker compose -f compose.dev.yaml up -d postgres
uv run pytest
```

Static checks:

```bash
uv run ruff check src tests migrations
uv run mypy src/postgres_queue
```

## 7. Configuration reference

All service settings use the `PQ_` prefix. See the table in [README.md](../README.md#configuration) for the complete list. The most important deployment settings are:

- `PQ_DATABASE_URL`: set automatically by `compose.yaml`; do not set it manually when using Compose.
- `PQ_PUBLIC_URL`: address used by clients.
- `PQ_CREDENTIALS`: local SigV4 access keys and secrets.
- `PQ_REGION` and `PQ_ACCOUNT_ID`: synthetic identity used in signatures, URLs, and ARNs.
- `PQ_BIND_IP` and `PQ_HTTP_PORT`: host-side Compose exposure.
- `PQ_ADMIN_ENABLED` and `PQ_ADMIN_TOKEN`: optional read-only queue health dashboard at `/admin` (disabled unless explicitly enabled; token required when enabled).

## 8. Air-gapped installation

The air-gapped server does not need internet access or a package registry. Build and transfer OCI images from a connected machine.

### 8.1 Prepare images on a connected machine

The target CPU architecture must match the images. For example, if the server is `linux/amd64` and you are building on an Apple Silicon laptop, build for that platform:

```bash
docker build --platform linux/amd64 -t postgres-queue:0.1.0 .
docker pull --platform linux/amd64 postgres:16
```

If the connected machine has the same architecture as the server, the default platform is sufficient:

```bash
docker build -t postgres-queue:0.1.0 .
docker pull postgres:16
```

The image tag must match `PQ_IMAGE` in the target `.env`.

Export both images into one archive:

```bash
docker save postgres-queue:0.1.0 postgres:16 | gzip > postgres-queue-images.tar.gz
```

Transfer the archive and the deployment files to the air-gapped server through your approved media or transfer process:

- `postgres-queue-images.tar.gz`
- `compose.yaml`
- `.env.example` or a prepared `.env`

Do not put real secrets in the image archive. Transfer `.env` separately and protect it.

### 8.2 Install on the air-gapped server

Create an installation directory and place `compose.yaml` and `.env` in it. Edit `.env` as described earlier. Ensure `PQ_IMAGE` matches the loaded application image, for example `postgres-queue:0.1.0`.

Load the images:

```bash
docker load < postgres-queue-images.tar.gz
docker images | grep -E 'postgres-queue|postgres'
```

Start the stack without attempting to pull or build anything:

```bash
docker compose up -d --no-build
docker compose ps -a
```

The migration container applies the schema from the image, exits with code 0, and the queue starts. Verify with the checks in [Path B](#b4-check-the-service-endpoints) on the server, and run [B5](#b5-verify-an-sqs-operation) from an allowed client machine that has an SQS SDK installed.

At runtime the stack needs no outbound network access. Only clients on the permitted network need to reach the published queue port or reverse proxy.

## 9. Troubleshooting

### The queue container is not running

Check the migration container first:

```bash
docker compose ps -a
docker compose logs migrate
docker compose logs queue
```

Common causes:

- `.env` is missing, or `POSTGRES_PASSWORD` is not set. Compose refuses to resolve the configuration.
- `PQ_CREDENTIALS` is not valid JSON.
- The PostgreSQL password contains characters that break the database URL.
- The image tag in `PQ_IMAGE` does not exist locally after an image transfer.
- PostgreSQL is still starting; wait for its health check and retry.

### `/readyz` returns HTTP 503

The service cannot reach PostgreSQL or the database schema is not at the expected migration revision. Check PostgreSQL health and apply migrations:

```bash
docker compose ps -a
docker compose run --rm migrate
docker compose up -d --no-deps queue
docker compose logs queue
```

In the host development workflow, check that `docker compose -f compose.dev.yaml up -d postgres` is running and that `uv run postgres-queue migrate` completed.

### Clients cannot connect from another machine

- `PQ_BIND_IP` must be `0.0.0.0` for direct access, or a reverse proxy must be listening on the server's network interface.
- Allow the port through the firewall.
- `PQ_PUBLIC_URL` must be an address the client can reach, not `localhost` unless the client is on the server.
- Clients must use that same address as `endpoint_url`.
- If using TLS, configure both the proxy and `PQ_PUBLIC_URL` for HTTPS.

### Authentication errors

- `InvalidSecurity`: access key ID is unknown, or the credential scope/region is wrong.
- `SignatureDoesNotMatch`: secret does not match, or the proxy changed a signed header such as `Host`.
- `RequestExpired`: client/server clocks differ by more than 300 seconds; synchronize time.
- `MissingAuthenticationToken`: the client did not sign the request or omitted credentials.
- The region passed to the SDK must match `PQ_REGION`.
- Queue URLs are tied to `PQ_PUBLIC_URL` and `PQ_ACCOUNT_ID`. If you change them, update clients and recreate the queue container so new queue URLs are generated.

### Port already in use

Change `PQ_HTTP_PORT` in `.env`, make sure `PQ_PUBLIC_URL` uses the same port, then recreate the stack:

```bash
docker compose up -d
```

### Database password problems

`POSTGRES_PASSWORD` is inserted directly into the connection URL by Compose. Use only URL-safe characters. If you need a different secret format, change the password consistently and recreate the database and service; do not change only one of them.

### Messages disappear or queues are missing after restart

Check that you did not run `docker compose down -v`. That command deletes the PostgreSQL volume. Also check message retention periods and whether the queue was purged or deleted.

## 10. Uninstall

Stop the stack and remove its containers and database volume:

```bash
docker compose down -v
```

Stop and remove the development database:

```bash
docker compose -f compose.dev.yaml down -v
```

Remove the locally built image when it is no longer needed:

```bash
docker image rm postgres-queue:0.1.0
```
