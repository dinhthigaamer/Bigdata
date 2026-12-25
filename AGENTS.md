# Repository Guidelines

## Project Structure & Module Organization

This repository contains a multi-layer bike-share data platform. `ingestion/` polls GBFS and weather sources; `common/` holds shared schemas and envelopes; `speed/` processes Kafka streams; `batch/` handles Bronze/Silver/Gold jobs and Airflow DAGs; `serving/` defines ClickHouse schemas, Grafana dashboards, and serving utilities; `ml/` contains forecasting and clustering; `gbfs_simulator/` provides simulated feeds and load tools. Tests live beside their modules in `*/tests/` or as `ml/test_*.py`. Static fixtures are under `static_data/`.

## Build, Test, and Development Commands

- `docker compose up -d --build` builds and starts the root stack, including Kafka, ClickHouse, serving initialization, Spark, and Grafana.
- `docker compose ps -a` checks service health and initialization status.
- `python -m pytest serving/tests/test_serving_units.py -q` runs Serving unit tests without requiring a live ClickHouse service (install `serving/requirements.txt` first).
- `python -m pytest ingestion/tests/ -q` runs ingestion tests; use module-specific suites similarly for `batch/`, `speed/`, and `gbfs_simulator/`.
- `python -m ingestion.polling --once` runs one ingestion cycle; `python -m serving.monitoring.metrics_exporter --once` publishes one metrics cycle when its services are available.

## Coding Style & Naming Conventions

Use four spaces for Python indentation, `snake_case` for modules/functions/variables, and `PascalCase` for classes. Keep shared data contracts in `common/` and use typed, focused helpers. Name tests `test_*.py` and test functions `test_*`. Keep SQL DDL in numbered files under `serving/clickhouse/init/`; dashboard JSON belongs in `serving/grafana/dashboards/`. No repository-wide formatter or linter is configured; follow nearby style and keep JSON valid.

## Testing Guidelines

Use pytest. Run the narrow module suite for the files changed, then broader suites when practical. Tests should cover schema compatibility, data edge cases, and dashboard query contracts. Serving unit tests use local fixtures and do not need a running database; integration and Docker checks do.

## Commit & Pull Request Guidelines

Recent commits use concise prefixes such as `feat(batch):`, `fix(speed):`, and `test ml module`; follow that pattern and state the affected layer. PRs should summarize behavior and affected services, list commands and test results, link relevant issues/tasks, and include screenshots for Grafana/dashboard changes. Call out required environment variables or DDL migrations.

## Security & Configuration

Keep credentials and tokens in environment variables or local `.env` files; do not commit secrets, generated data, or runtime output. Check `.gitignore` before adding fixtures or artifacts.
