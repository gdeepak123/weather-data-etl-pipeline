# Weather Data ETL Pipeline

## Business Requirement
Ecosystem and biogeochemical models require clean, unit-harmonized daily weather (temperature, precipitation, solar radiation, humidity) as a core model input. Raw station feeds arrive in inconsistent units with occasional sensor faults. This pipeline standardizes and validates weather data so downstream modeling receives trustworthy, audit-ready inputs.

## Overview
Generates/ingests raw daily station observations, converts imperial units to SI, validates physical plausibility (e.g. tmax >= tmin, RH in [0,100]), rejects and logs bad records, and loads a clean table into PostgreSQL.

## Tech Stack
- Python (pandas, numpy)\n- PostgreSQL via SQLAlchemy\n- pytest for unit tests\n- Docker

## Getting Started
```bash
pip install -r requirements.txt
python src/pipeline.py
```

## Testing
```bash
pytest tests/ -v
```
