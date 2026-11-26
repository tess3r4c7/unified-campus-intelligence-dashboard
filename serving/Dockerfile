FROM python:3.12-slim

WORKDIR /app
COPY serving/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Build context is the repo root (see docker-compose.yml) so the image can
# include the ml/ package that the API imports. Self-contained: no bind mounts.
COPY serving /app/serving
COPY ml /app/ml

ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
EXPOSE 8000 8501
