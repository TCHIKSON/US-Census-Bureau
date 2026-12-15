# Image "census-ingestion" : producteurs Kafka + script de récupération des données + tests.
# Le broker lui-même utilise l'image officielle apache/kafka (voir docker-compose.yml) :
# inutile de la reconstruire, toute sa configuration passe par kafka/config/broker.env.
FROM python:3.13-slim-bookworm

# curl : téléchargements résumables d'init.sh ; ca-certificates : HTTPS vers census.gov
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY config/ ./config/
COPY producers/ ./producers/
COPY tests/ ./tests/
COPY pytest.ini .

ENV PYTHONUNBUFFERED=1 \
    CONFIG_DIR=/app/config \
    STATE_DIR=/data/state/producers \
    KAFKA_BOOTSTRAP_SERVERS=kafka:9092

# Utilisateur non root (les données sont écrites dans le volume /data)
RUN useradd --create-home --uid 1000 census && mkdir -p /data && chown census /data
USER census

ENTRYPOINT ["python", "-m", "producers"]
CMD ["--help"]
