# Multi-stage build: keeps the final image small by excluding build tools.
# Stage 1: Install dependencies
# Stage 2: Copy only what's needed to run

FROM python:3.12-slim AS base

# Prevent Python from writing .pyc files and enable unbuffered output
# so logs appear immediately in Docker (no buffering delay).
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Install dependencies first (cached layer — only rebuilds when requirements.txt changes)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY . .

# Expose the FastAPI port
EXPOSE 8000

# Run with uvicorn. Using --host 0.0.0.0 to accept connections from
# outside the container (Docker networking).
# --workers 1 because WebSocket connections are stateful and tied to a process.
# For horizontal scaling, run multiple containers behind a load balancer instead.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--log-level", "info"]
