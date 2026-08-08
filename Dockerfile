# CBT Centre Server – production image
FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

# System deps for PDF/OCR (optional but useful)
RUN apt-get update && apt-get install -y --no-install-recommends \
        libpq5 \
        tesseract-ocr \
        poppler-utils \
        curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --upgrade pip && pip install -r requirements.txt

COPY . .

# Writable data (uploads, logs) – mount a volume in production
RUN mkdir -p /app/data/uploads/proctor

EXPOSE 5000

# Default: Gunicorn. Override with docker-compose or `docker run` if needed.
CMD ["gunicorn", "-c", "gunicorn_config.py", "app:app"]
