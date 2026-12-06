FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app/src

COPY requirements.txt /app/
RUN pip install --no-cache-dir -r requirements.txt

COPY src /app/src

# Runs the full pipeline (use `python -m pipeline.bootstrap` for an infra-only check).
CMD ["python", "-m", "pipeline.main"]
