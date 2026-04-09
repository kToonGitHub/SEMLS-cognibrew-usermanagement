FROM python:3.12-slim

# Keep Python output unbuffered and avoid .pyc files
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

# Install system deps
# - build-essential helps compile if a wheel isn't found
# - supervisor to run multiple processes
# - curl for healthchecks or diagnostics
# - ca-certificates for outbound HTTPS
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    supervisor \
    curl \
    ca-certificates \
    libpq-dev \
  && rm -rf /var/lib/apt/lists/*

# Create app directory
WORKDIR /app

# Install Python deps first (better cache)
COPY requirements.txt /app/requirements.txt
# Upgrade pip tooling for best wheel support, then install requirements
RUN pip install --no-cache-dir --upgrade pip setuptools wheel \
 && pip install --no-cache-dir -r /app/requirements.txt

# Copy application source and supervisor config
COPY . /app
COPY supervisord.conf /etc/supervisor/conf.d/supervisord.conf

# Create non-root user and ensure log directories exist and are writable
RUN useradd -m appuser \
 && mkdir -p /var/log/supervisor \
 && chown -R appuser:appuser /var/log/supervisor \
 && chown -R appuser:appuser /app

USER appuser

# Expose REST (Flask via Gunicorn) and gRPC
EXPOSE 5001 50051

# Run all processes under Supervisor
CMD ["supervisord", "-c", "/etc/supervisor/conf.d/supervisord.conf", "-n"]
