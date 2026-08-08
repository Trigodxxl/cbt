#!/bin/bash
# Quick start for CBT centre production server
set -e
cd "$(dirname "$0")"

if [ ! -f .env ]; then
  echo "Creating .env from example..."
  cp .env.example .env
  echo ">>> Edit .env and set a strong SECRET_KEY before going live <<<"
fi

# Load environment
set -a
# shellcheck disable=SC1091
source .env
set +a

# Ensure upload dir exists
mkdir -p data/uploads/proctor

echo "Starting CBT server with Gunicorn..."
echo "  DATABASE_URL host: ${DATABASE_URL##*@}"
if [ -n "$REDIS_URL" ]; then
  echo "  REDIS_URL:        ${REDIS_URL}"
else
  echo "  REDIS_URL:        (not set – LIVE_FRAMES and sessions are per-process / cookies)"
fi
exec gunicorn -c gunicorn_config.py app:app
