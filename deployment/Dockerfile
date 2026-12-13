# Render backend image; Vercel builds the frontend independently.
FROM python:3.11-slim-bookworm
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    AGRIPULSE_ROOT=/app \
    AGRIPULSE_ENV=production \
    AGRIPULSE_BOOTSTRAP_ADMIN=false \
    AGRIPULSE_COOKIE_SECURE=true \
    PORT=8000
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates tzdata libgomp1 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --create-home app
COPY application/backend/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir --only-binary=:all: -r requirements.txt
COPY application/backend ./application/backend
COPY scripts/update_open_meteo_forecast.py ./scripts/
COPY models/multicrop/multicrop_model_registry.json ./models/multicrop/
COPY models/multicrop/multicrop_model_metrics.parquet ./models/multicrop/
COPY models/multicrop/multicrop_feature_importance.parquet ./models/multicrop/
COPY data/serving/multicrop ./data/serving/multicrop
# GIS artifacts require redistribution permission; do not force-add ignored data to Git.
COPY data/serving/grid_1km_web.geojson.gz ./data/serving/
COPY data/serving/gialai_districts_simplified.geojson ./data/serving/
COPY data/raw/open_meteo/forecast ./data/raw/open_meteo/forecast
COPY data/raw/open_meteo/forecast_status.json ./data/raw/open_meteo/forecast_status.json
COPY data/data_catalog.csv ./data/data_catalog.csv
COPY reports/multicrop_machine_learning/feature_selection.csv ./reports/multicrop_machine_learning/
COPY reports/multicrop_machine_learning/feature_group_ablation_val.csv ./reports/multicrop_machine_learning/
COPY reports/multicrop_machine_learning/clustering_k_sweep.csv ./reports/multicrop_machine_learning/
COPY reports/multicrop_machine_learning/hyperparameter_trials.csv ./reports/multicrop_machine_learning/
COPY reports/multicrop_machine_learning/dataset_split_report.csv ./reports/multicrop_machine_learning/
COPY reports/multicrop_machine_learning/model_comparison.csv ./reports/multicrop_machine_learning/
RUN mkdir -p /app/logs && chown -R app:app /app/logs /app/data/raw/open_meteo
USER app
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=10s --start-period=180s --retries=3 \
    CMD python -c "import os,urllib.request; req=urllib.request.Request('http://127.0.0.1:'+os.getenv('PORT','8000')+'/api/health',headers={'Host':os.getenv('AGRIPULSE_ALLOWED_HOSTS','localhost').split(',')[0]}); urllib.request.urlopen(req,timeout=8)"
# Trust forwarded client/scheme headers only from explicitly configured proxy addresses.
CMD ["sh", "-c", "exec uvicorn application.backend.main:app --host 0.0.0.0 --port \"${PORT:-8000}\" --workers 1 --no-access-log --forwarded-allow-ips \"${FORWARDED_ALLOW_IPS:-127.0.0.1}\""]
