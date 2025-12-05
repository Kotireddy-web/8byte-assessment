# Dockerized Stock Pipeline (Airflow + PostgreSQL)

A complete Dockerized data pipeline that fetches daily stock market data from Alpha Vantage API and stores it in PostgreSQL using Apache Airflow as the orchestrator.

## Overview

This project demonstrates:
- **Docker Compose**: Orchestrates PostgreSQL and Airflow containers
- **Apache Airflow**: DAG-based workflow scheduling and execution
- **Data Pipeline**: Fetches stock data, parses JSON, and stores in PostgreSQL
- **Error Handling**: Comprehensive try-except blocks and missing data management
- **Security**: Environment variables for API keys and database credentials
- **Scalability**: Designed to handle multiple stocks and high-frequency updates

## Prerequisites

- Docker (version 20.10+)
- Docker Compose (version 1.29+)
- Free API key from Alpha Vantage (https://www.alphavantage.co/support/#api-key)
- Terminal/Command Prompt with bash capabilities

## Project Structure

dockerized-stock-pipeline/
├── docker-compose.yml
├── .env
├── README.md
├── sql/
│   └── init.sql
├── airflow/
│   ├── dags/
│   │   └── stock_pipeline_dag.py
│   └── wait-for-postgres.sh
└── scripts/
    └── fetch_and_load_stocks.py

## Quick Start

1. Get API Key

Visit https://www.alphavantage.co/support/#api-key and register for a free API key.

2. Configure Environment

Create `.env` file in project root and update `STOCK_API_KEY` with your actual key.

3. Start Services

```bash
docker-compose up --build
```

4. Access Airflow UI

Open browser: http://localhost:8080

Default credentials:

Username: admin
Password: admin

5. Enable and Trigger DAG

In Airflow UI, find `stock_pipeline_dag`, enable it and trigger a run.

6. Verify Data in PostgreSQL

```bash
docker exec -it <postgres_container> psql -U airflow -d airflow -c "SELECT * FROM stock_prices ORDER BY price_timestamp DESC LIMIT 10;"
```

## Notes

- Alpha Vantage free tier limits to 5 requests per minute. Adjust schedule or upgrade if necessary.
- The project is provided as an educational submission and is ready to run with the instructions above.
