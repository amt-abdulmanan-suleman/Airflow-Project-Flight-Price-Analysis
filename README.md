# Flight Price Analysis Pipeline — Documentation

## Pipeline Architecture

```
CSV File (include/)
       │
       ▼
┌──────────────┐     ┌──────────────┐     ┌─────────────────────┐     ┌──────────────────┐
│  1. Ingest   │────▶│  2. Validate │────▶│ 3. Transform & KPI  │────▶│ 4. Load to       │
│  CSV → MySQL │     │  Data        │     │    Computation      │     │    PostgreSQL    │
└──────────────┘     └──────────────┘     └─────────────────────┘     └──────────────────┘
     MySQL                MySQL                  MySQL                    PostgreSQL
  (flight_raw)      (flight_validated)    (flight_transformed +       (all tables
                                           kpi_* tables)              replicated)
```

## Technologies

| Component            | Technology                |
|----------------------|---------------------------|
| Orchestration        | Apache Airflow (Astronomer) |
| Staging Database     | MySQL 8                   |
| Analytics Database   | PostgreSQL 13             |
| Data Processing      | Python (pandas)           |
| Data Source          | Kaggle CSV                |

## DAG: `flights_price_analysis_pipeline`

**Schedule:** Manual trigger (`schedule_interval=None`)  
**Tags:** `flights`, `etl`, `analytics`

### Task Descriptions

#### Task 1: `ingest_csv_to_mysql`
- Reads `Flight_Price_Dataset_of_Bangladesh.csv` from the `include/` directory
- Loads all rows into MySQL table `flight_raw` (replace on each run)
- Preserves original column structure and data types

#### Task 2: `validate_data`
- **Column check:** Verifies all required columns exist: Airline, Source, Destination, Base Fare, Tax & Surcharge, Total Fare
- **Null handling:** Drops rows where Airline, Source, or Destination are null
- **Type coercion:** Converts fare columns to numeric; fills non-parseable values with 0
- **Negative fare correction:** Converts negative fares to their absolute values
- **String cleanup:** Strips whitespace from categorical fields
- **Total Fare recalculation:** Corrects rows where Total Fare ≠ Base Fare + Tax & Surcharge
- Writes cleaned data to `flight_validated`

#### Task 3: `transform_and_compute_kpis`
- Recalculates `Total Fare = Base Fare + Tax & Surcharge` for consistency
- Computes 4 KPI tables:

| KPI Table                      | Description                                                  |
|--------------------------------|--------------------------------------------------------------|
| `kpi_avg_fare_by_airline`      | Average Total Fare grouped by Airline                        |
| `kpi_seasonal_fare`            | Average fare and booking count for Peak vs Non-Peak seasons  |
| `kpi_booking_count_by_airline` | Number of bookings per Airline                               |
| `kpi_popular_routes`           | Top 20 Source→Destination pairs by booking count             |

- Saves transformed data to `flight_transformed`

#### Task 4: `load_to_postgres`
- Transfers 5 tables from MySQL to PostgreSQL:
  - `flight_transformed`
  - `kpi_avg_fare_by_airline`
  - `kpi_seasonal_fare`
  - `kpi_booking_count_by_airline`
  - `kpi_popular_routes`
- Uses `if_exists="replace"` for idempotent runs

## KPI Definitions

### 1. Average Fare by Airline
- **Metric:** Mean of `Total Fare (BDT)` grouped by `Airline`
- **Purpose:** Compare pricing across airlines

### 2. Seasonal Fare Variation
- **Peak seasons defined as:** Eid, Winter Holidays, Hajj (from `Seasonality` column)
- **Metric:** Average fare and booking count for Peak vs Non-Peak
- **Purpose:** Understand price sensitivity to seasonal demand

### 3. Booking Count by Airline
- **Metric:** Count of records per `Airline`
- **Purpose:** Identify market share by volume

### 4. Most Popular Routes
- **Metric:** Top 20 Source→Destination pairs ranked by booking count
- **Purpose:** Identify high-demand corridors

## Infrastructure Setup

### Docker Services (docker-compose.override.yml)
- **MySQL:** Port 3307 (host) → 3306 (container), database `flight_staging`
- **PostgreSQL:** Port 5433 (host) → 5432 (container), database `flight_analytics`

### Airflow Connections (airflow_settings.yaml)
- `mysql_staging` → MySQL staging database
- `postgres_analytics` → PostgreSQL analytics database

## How to Run

```bash
astro dev start
# Navigate to Airflow UI at http://localhost:8080
# Trigger DAG: flights_price_analysis_pipeline
```

## Challenges & Resolutions

| Challenge | Resolution |
|-----------|-----------|
| CSV has inconsistent Total Fare values (doesn't match Base + Tax) | Validation task recalculates and corrects mismatches |
| Some rows have negative fare values | Absolute value correction applied during validation |
| Seasonality column needed for peak/non-peak classification | Mapped known peak season labels (Eid, Winter Holidays, Hajj) from the dataset |
| MySQL and PostgreSQL run alongside Airflow containers | Used `docker-compose.override.yml` to add services to the Astronomer network |
| Connection references use container hostnames, not localhost | Configured Airflow connections with Docker service names (`mysql`, `analytics_postgres`) |
