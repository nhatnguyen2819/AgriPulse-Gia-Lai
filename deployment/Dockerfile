# AgriPulse Gia Lai - Production Dockerfile (Multi-stage: Frontend Build + FastAPI Backend)
FROM node:20-alpine AS frontend-builder
WORKDIR /app/frontend
COPY application/frontend/package*.json ./
RUN npm ci
COPY application/frontend/ ./
RUN npm run build

FROM python:3.11-slim
WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    AGRIPULSE_ROOT=/app

COPY application/backend/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY application/backend ./application/backend
COPY src ./src
COPY models/multicrop/multicrop_model_registry.json ./models/multicrop/
COPY models/multicrop/multicrop_model_metrics.parquet ./models/multicrop/
COPY models/multicrop/multicrop_feature_importance.parquet ./models/multicrop/
COPY scripts ./scripts
COPY config ./config
COPY data/serving ./data/serving
COPY data/processed ./data/processed
COPY data/staging ./data/staging
COPY data/raw/boundaries ./data/raw/boundaries
COPY data/raw/open_meteo/forecast ./data/raw/open_meteo/forecast
COPY data/data_catalog.csv ./data/data_catalog.csv
COPY reports/multicrop_machine_learning/feature_selection.csv ./reports/multicrop_machine_learning/
COPY reports/multicrop_machine_learning/feature_group_ablation_val.csv ./reports/multicrop_machine_learning/
COPY reports/multicrop_machine_learning/clustering_k_sweep.csv ./reports/multicrop_machine_learning/
COPY reports/multicrop_machine_learning/hyperparameter_trials.csv ./reports/multicrop_machine_learning/
COPY reports/multicrop_machine_learning/dataset_split_report.csv ./reports/multicrop_machine_learning/
COPY reports/multicrop_machine_learning/model_comparison.csv ./reports/multicrop_machine_learning/
COPY --from=frontend-builder /app/frontend/dist ./application/frontend/dist

RUN mkdir -p /app/logs /app/reports

EXPOSE 8000

CMD ["uvicorn", "application.backend.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
