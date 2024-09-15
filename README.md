# NYC Citibike Real-Time Data Pipeline

A production-grade streaming data pipeline for NYC Citibike system, implementing real-time data ingestion, transformation, and analytics.

## Architecture

![Streaming Data Architecture](streaming_data_architecture.png)

## System Overview

This pipeline processes real-time bike-sharing data through three parallel workflows:
- **Real-Time Streaming**: Kafka → Databricks (PySpark) → Snowflake
- **Historical Analytics**: DBT transformations on Snowflake
- **Orchestration**: Dagster for CI/CD and scheduling

## Tech Stack

| Component | Technology |
|-----------|-----------|
| Message Queue | Apache Kafka (Confluent) |
| Stream Processing | PySpark on Databricks |
| Data Warehouse | Snowflake |
| Transformation | DBT |
| Orchestration | Dagster |
| Visualization | Streamlit |
| Testing | Chispa, Pytest |

## Data Sources

- **Station Status**: `https://gbfs.lyft.com/gbfs/1.1/bkn/en/station_status.json`
- **Station Information**: `https://gbfs.lyft.com/gbfs/1.1/bkn/en/station_information.json`
- **Historical Trips**: [Citibike System Data](https://citibikenyc.com/system-data)

## Pipeline Components

### 1. Streaming Pipeline
- Ingests real-time data from GBFS API endpoints
- Kafka topics with 6 partitions for parallel processing
- Micro-batch processing (10-minute windows)
- Schema validation and data quality checks
- Exactly-once semantics with checkpointing

### 2. Data Transformation
- PySpark structured streaming on Databricks
- Dynamic executor scaling (1-8 executors)
- JSON schema validation
- Nested data flattening and transformation
- Incremental materialization with partitioning

### 3. Data Warehouse
- Snowflake tables with clustering keys
- Role-based access control (RBAC)
- Resource monitoring and quotas
- Incremental snapshots for SCD Type 2

### 4. DBT Models
```
models/
├── staging/
│   ├── src_trips.sql
│   └── src_pricing_and_plan.sql
├── dim/
│   └── dim_station.sql
└── marts/
    └── fct_trips.sql
```

## Quick Start

### Prerequisites
- Python 3.11+
- Snowflake account
- Databricks workspace
- Confluent Kafka cluster

### Environment Setup

```bash
# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

### DBT Setup

```bash
# Initialize DBT
cd analytics_pipeline/dbt
dbt deps
dbt debug

# Run transformations
dbt run --full-refresh
dbt test
dbt snapshot
```

### Dagster Setup

```bash
# Start Dagster
cd analytics_pipeline/orchestration
DAGSTER_DBT_PARSE_PROJECT_ON_LOAD=1 dagster dev
```

Access Dagster UI at `http://localhost:3000`

## Snowflake Configuration

```sql
-- Create roles and warehouses
CREATE ROLE IF NOT EXISTS DBT_ANALYTICS_ADMIN_ROLE;
CREATE ROLE IF NOT EXISTS DATA_ADMIN_ROLE;
CREATE WAREHOUSE IF NOT EXISTS ANALYTICS_WH;
CREATE WAREHOUSE IF NOT EXISTS ETL_WH;

-- Create database and schema
CREATE DATABASE IF NOT EXISTS CITIBIKE;
CREATE SCHEMA IF NOT EXISTS CITIBIKE.RAW;

-- Set up resource monitors
CREATE RESOURCE MONITOR "MONITOR_QUOTA" WITH CREDIT_QUOTA = 2;
```

Full setup scripts available in `warehouse_config/snowflake_setup.sql`

## Data Models

### Staging Models
- `src_trips`: Cleansed trip data with surrogate keys
- `src_pricing_and_plan`: Pricing structure and plans

### Dimension Models
- `dim_station`: Station master data with unique stations

### Fact Models
- `fct_trips`: Trip facts with calculated pricing

### Snapshots
- `scd_pricing_and_plan`: Type 2 SCD for pricing history

## Testing

### DBT Tests
```bash
# Run all tests
dbt test

# Run specific model tests
dbt test --select dim_station
```

### Integration Tests
```bash
# Run PySpark integration tests
cd integration_tests
pytest tests/
```

## Data Quality

- **Schema Validation**: Kafka schema registry
- **Null Checks**: Generic tests on all models
- **Referential Integrity**: Relationship tests between facts and dimensions
- **Custom Tests**: Positive value checks, accepted values
- **Idempotency**: Exactly-once semantics with Kafka 3.0+

## Performance Optimizations

- Micro-batch processing (10-minute windows)
- Partition pruning on `batch_run_date`
- Clustering keys on high-cardinality columns
- Dynamic executor allocation
- Delta Lake for efficient upserts

## Monitoring

- Kafka lag monitoring
- Snowflake resource monitors
- Dagster run logs and alerts
- DBT test results tracking

## Project Structure

```
.
├── analytics_pipeline/          # DBT and Dagster projects
│   ├── dbt/                    # DBT transformations
│   └── orchestration/          # Dagster orchestration
├── streaming_jobs/             # PySpark streaming scripts
├── integration_tests/          # PySpark test suite
├── warehouse_config/           # Snowflake setup scripts
└── spark_dependencies/         # JAR files for Snowflake connector
```

## Documentation

Generate and view DBT documentation:
```bash
dbt docs generate
dbt docs serve
```

## Contributing

This is a reference implementation demonstrating modern data engineering practices:
- Streaming architecture patterns
- Data quality frameworks
- Infrastructure as code
- Testing strategies
- CI/CD with orchestration

## License

MIT License
