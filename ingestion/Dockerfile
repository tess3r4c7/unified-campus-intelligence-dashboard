FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY campus_pipeline ./campus_pipeline

# docker-compose.yml picks the command (simulator or consumer).
ENV PYTHONUNBUFFERED=1
