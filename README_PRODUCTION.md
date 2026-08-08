# CBT Centre Server – Production (10 000+ concurrent)

PostgreSQL + connection pooling + Redis (shared proctor frames & sessions) + Gunicorn + optional full Docker stack.

---

## What this version fixes

| Item | Status |
|------|--------|
| SQLite → PostgreSQL + pool | Done |
| Shared SECRET_KEY via env | Done |
| **LIVE_FRAMES across workers** | **Redis** (falls back to in-process if Redis is down) |
| **Server-side sessions** | **Redis** when `REDIS_URL` is set (else signed cookies) |
| **App Dockerfile** | Included – full `docker compose up` stack |

---

## Fastest path: full Docker stack

```bash
cd cbt_production

# Optional: put a strong key in .env
echo "SECRET_KEY=$(python3 -c 'import secrets; print(secrets.token_hex(32))')" > .env

docker compose up -d --build
```

Then open: **http://SERVER-IP:5000**

Services started:
- `postgres` – database
- `redis` – shared LIVE_FRAMES + sessions
- `app` – Gunicorn (8 workers × 4 threads by default)

Logs: `docker compose logs -f app`

---

## Native install (no Docker for the app)

### 1. PostgreSQL + Redis

```bash
# Ubuntu/Debian example
sudo apt update
sudo apt install -y postgresql postgresql-contrib redis-server
sudo -u postgres createuser -P cbt    # password e.g. cbtpass
sudo -u postgres createdb -O cbt cbt
sudo systemctl enable --now redis-server
```

Or only DB/Redis in Docker:
```bash
docker compose up -d postgres redis
```

### 2. Python app

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
# edit .env – set SECRET_KEY, DATABASE_URL, REDIS_URL
```

### 3. Run

```bash
# Dev / light load
python app.py

# Production
./run_production.sh
# or:
gunicorn -c gunicorn_config.py app:app
```

---

## Default logins (change immediately)

| Role    | Username  | Password    |
|---------|-----------|-------------|
| Admin   | admin     | admin123    |
| Student | student1  | student123  |

---

## Tuning for ~10 000 concurrent students

1. **Hardware (single centre server)**  
   16–32 cores, 32–64 GB RAM, SSD, Gigabit LAN.

2. **Gunicorn**  
   ```bash
   GUNICORN_WORKERS=16 GUNICORN_THREADS=8 gunicorn -c gunicorn_config.py app:app
   ```

3. **PostgreSQL**  
   `max_connections=200–400`, shared_buffers ≈ 25 % of RAM.  
   Consider PgBouncer when connections climb.

4. **Redis**  
   Already configured in docker-compose with 256 MB maxmemory + LRU.  
   Increase if you keep many live proctor frames.

5. **Pool sizes** (`.env`)  
   ```
   DB_POOL_MIN=10
   DB_POOL_MAX=60
   ```

6. **Load-test before exam day** with Locust or k6.

7. **nginx** in front for real TLS (sample config in earlier notes).

---

## How the three previous caveats are solved

### 1. LIVE_FRAMES
- `live_frame_set()` / `live_frame_get()` store the latest JPEG in **Redis** (`cbt:live_frame:{attempt_id}`).
- All Gunicorn workers see the same frames.
- Admin monitor uses `/proctor/live/<attempt_id>.jpg` which reads from Redis first, then falls back to disk.
- If Redis is down, the app falls back to an in-process dict (single-worker safe).

### 2. Sessions
- When `REDIS_URL` is set and Redis is reachable → **Flask-Session** stores sessions in Redis.
- Works across workers and multiple app machines.
- If Redis is unavailable → automatic fallback to signed cookies (same as before).

### 3. Dockerfile
- `Dockerfile` builds the app image.
- `docker-compose.yml` runs **postgres + redis + app** together.
- Uploads are on a Docker volume so they survive container restarts.

---

## Environment variables

| Variable | Default | Purpose |
|----------|---------|---------|
| `DATABASE_URL` | `postgresql://cbt:cbtpass@127.0.0.1:5432/cbt` | Postgres |
| `REDIS_URL` | empty | Redis for frames + sessions |
| `USE_REDIS_SESSIONS` | `1` | Use Redis for sessions when Redis is up |
| `SECRET_KEY` | auto / file | Must be identical on every worker |
| `DB_POOL_MIN` / `DB_POOL_MAX` | 5 / 40 | Connection pool |
| `GUNICORN_WORKERS` / `THREADS` | cpu-based / 4 | Concurrency |
| `UPLOAD_FOLDER` | `./data/uploads` | Proctor images & uploads |

---

## Backup

- Postgres: `docker compose exec postgres pg_dump -U cbt cbt > backup.sql`
- Uploads volume / `data/uploads`
- Redis is ephemeral for frames (AOF is enabled in compose if you want persistence)

Change the default admin password on first login.
