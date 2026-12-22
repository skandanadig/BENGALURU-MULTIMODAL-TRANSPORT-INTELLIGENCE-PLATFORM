FROM python:3.11-slim

WORKDIR /app

# Create two isolated venvs to keep Engine.IO 3 (collector) and NiceGUI (Engine.IO 4) clean
COPY requirements-collector.txt requirements-dashboard.txt ./
RUN python -m venv /opt/venv-collector && \
    /opt/venv-collector/bin/pip install --no-cache-dir -r requirements-collector.txt && \
    python -m venv /opt/venv-dashboard && \
    /opt/venv-dashboard/bin/pip install --no-cache-dir -r requirements-dashboard.txt

COPY src/ ./src/
COPY data/config/ ./data/config/
COPY data/processed/routes.parquet ./data/processed/routes.parquet
COPY data/processed/route_stops.parquet ./data/processed/route_stops.parquet
COPY data/processed/stops.parquet ./data/processed/stops.parquet
COPY start.sh ./start.sh
RUN chmod +x ./start.sh

EXPOSE 8000
CMD ["./start.sh"]
