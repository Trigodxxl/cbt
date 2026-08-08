# Gunicorn configuration for high-concurrency CBT centre
# Start with:
#   gunicorn -c gunicorn_config.py app:app
#
# Or override on the command line:
#   gunicorn -w 8 -k gthread --threads 4 -b 0.0.0.0:5000 app:app

import multiprocessing
import os

# Workers ≈ 2–4 × CPU cores for a mixed I/O workload
workers = int(os.environ.get("GUNICORN_WORKERS", max(4, multiprocessing.cpu_count() * 2)))
worker_class = "gthread"
threads = int(os.environ.get("GUNICORN_THREADS", "4"))

bind = os.environ.get("GUNICORN_BIND", "0.0.0.0:5000")
timeout = 120
keepalive = 5
max_requests = 2000          # recycle workers periodically to avoid memory growth
max_requests_jitter = 200

accesslog = "-"
errorlog = "-"
loglevel = "info"

# Preload app so the DB pool is created once per worker, not per request
preload_app = True
