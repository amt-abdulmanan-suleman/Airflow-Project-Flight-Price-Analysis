from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from airflow.hooks.base import BaseHook
import pandas as pd
from sqlalchemy import create_engine, text
import logging

logger = logging.getLogger(__name__)

CSV_PATH = "/usr/local/airflow/include/Flight_Price_Dataset_of_Bangladesh.csv"

REQUIRED_COLUMNS = [
    "Airline", "Source", "Destination",
    "Base Fare (BDT)", "Tax & Surcharge (BDT)", "Total Fare (BDT)",
]

PEAK_SEASONS = ["Eid", "Winter Holidays", "Hajj"]


def get_mysql_engine():
    conn = BaseHook.get_connection("mysql_staging")
    url = f"mysql+pymysql://{conn.login}:{conn.password}@{conn.host}:{conn.port}/{conn.schema}"
    return create_engine(url)


def get_pg_engine():
    conn = BaseHook.get_connection("postgres_analytics")
    url = f"postgresql+psycopg2://{conn.login}:{conn.password}@{conn.host}:{conn.port}/{conn.schema}"
    return create_engine(url)


# ── Task 1: Ingest CSV into MySQL staging ──────────────────────────────────
def ingest_csv():
    df = pd.read_csv(CSV_PATH)
    logger.info(f"Read {len(df)} rows from CSV")

    engine = get_mysql_engine()
    df.to_sql("flight_raw", engine, if_exists="replace", index=False)
    logger.info("Loaded data into MySQL staging table 'flight_raw'")


# ── Task 2: Validate data ──────────────────────────────────────────────────
def validate_data():
    engine = get_mysql_engine()
    df = pd.read_sql("SELECT * FROM flight_raw", engine)

    # Check required columns
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")
    logger.info("All required columns present")

    # Handle nulls: drop rows where key columns are all null, fill others
    before = len(df)
    df.dropna(subset=["Airline", "Source", "Destination"], inplace=True)
    logger.info(f"Dropped {before - len(df)} rows with null Airline/Source/Destination")

    # Coerce fare columns to numeric, fill NaN with 0
    for col in ["Base Fare (BDT)", "Tax & Surcharge (BDT)", "Total Fare (BDT)"]:
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)

    # Flag negative fares → set to absolute value
    for col in ["Base Fare (BDT)", "Tax & Surcharge (BDT)", "Total Fare (BDT)"]:
        neg_count = (df[col] < 0).sum()
        if neg_count:
            logger.warning(f"{neg_count} negative values in '{col}' corrected to absolute")
            df[col] = df[col].abs()

    # Strip whitespace from string columns
    for col in ["Airline", "Source", "Destination"]:
        df[col] = df[col].astype(str).str.strip()

    # Recalculate Total Fare where it doesn't match
    calculated = df["Base Fare (BDT)"] + df["Tax & Surcharge (BDT)"]
    mismatch = (df["Total Fare (BDT)"] - calculated).abs() > 0.01
    logger.info(f"Correcting Total Fare for {mismatch.sum()} rows")
    df.loc[mismatch, "Total Fare (BDT)"] = calculated[mismatch]

    df.to_sql("flight_validated", engine, if_exists="replace", index=False)
    logger.info(f"Validated data: {len(df)} rows written to 'flight_validated'")


# ── Task 3: Transform & compute KPIs ───────────────────────────────────────
def transform_and_compute_kpis():
    engine = get_mysql_engine()
    df = pd.read_sql("SELECT * FROM flight_validated", engine)

    # Ensure Total Fare is computed
    df["Total Fare (BDT)"] = df["Base Fare (BDT)"] + df["Tax & Surcharge (BDT)"]

    # Parse departure date for seasonality analysis
    df["Departure Date & Time"] = pd.to_datetime(df["Departure Date & Time"], errors="coerce")

    # ── KPI 1: Average Fare by Airline ──
    avg_fare = (
        df.groupby("Airline")["Total Fare (BDT)"]
        .mean()
        .reset_index()
        .rename(columns={"Total Fare (BDT)": "avg_total_fare"})
        .round(2)
    )
    avg_fare.to_sql("kpi_avg_fare_by_airline", engine, if_exists="replace", index=False)

    # ── KPI 2: Seasonal Fare Variation ──
    df["is_peak"] = df["Seasonality"].isin(PEAK_SEASONS)
    seasonal = (
        df.groupby("is_peak")["Total Fare (BDT)"]
        .agg(["mean", "count"])
        .reset_index()
        .rename(columns={"mean": "avg_fare", "count": "booking_count"})
        .round(2)
    )
    seasonal["season_type"] = seasonal["is_peak"].map({True: "Peak", False: "Non-Peak"})
    seasonal.drop(columns="is_peak", inplace=True)
    seasonal.to_sql("kpi_seasonal_fare", engine, if_exists="replace", index=False)

    # ── KPI 3: Booking Count by Airline ──
    booking_count = (
        df.groupby("Airline")
        .size()
        .reset_index(name="booking_count")
    )
    booking_count.to_sql("kpi_booking_count_by_airline", engine, if_exists="replace", index=False)

    # ── KPI 4: Most Popular Routes ──
    popular_routes = (
        df.groupby(["Source", "Source Name", "Destination", "Destination Name"])
        .size()
        .reset_index(name="booking_count")
        .sort_values("booking_count", ascending=False)
        .head(20)
    )
    popular_routes.to_sql("kpi_popular_routes", engine, if_exists="replace", index=False)

    # Save transformed data
    df.drop(columns=["is_peak"], inplace=True)
    df.to_sql("flight_transformed", engine, if_exists="replace", index=False)
    logger.info("KPIs computed and transformed data saved to MySQL")


# ── Task 4: Load to PostgreSQL ──────────────────────────────────────────────
def load_to_postgres():
    mysql_engine = get_mysql_engine()
    pg_engine = get_pg_engine()

    tables = [
        "flight_transformed",
        "kpi_avg_fare_by_airline",
        "kpi_seasonal_fare",
        "kpi_booking_count_by_airline",
        "kpi_popular_routes",
    ]

    for table in tables:
        df = pd.read_sql(f"SELECT * FROM {table}", mysql_engine)
        df.to_sql(table, pg_engine, if_exists="replace", index=False)
        logger.info(f"Loaded {len(df)} rows into PostgreSQL table '{table}'")

    logger.info("All data loaded to PostgreSQL analytics database")


# ── DAG Definition ──────────────────────────────────────────────────────────
with DAG(
    dag_id="flights_price_analysis_pipeline",
    description="End-to-end flight price analysis: CSV → MySQL → Transform/KPI → PostgreSQL",
    schedule=None,
    start_date=datetime(2026, 3, 17),
    catchup=False,
    tags=["flights", "etl", "analytics"],
) as dag:

    t1 = PythonOperator(task_id="ingest_csv_to_mysql", python_callable=ingest_csv)
    t2 = PythonOperator(task_id="validate_data", python_callable=validate_data)
    t3 = PythonOperator(task_id="transform_and_compute_kpis", python_callable=transform_and_compute_kpis)
    t4 = PythonOperator(task_id="load_to_postgres", python_callable=load_to_postgres)

    t1 >> t2 >> t3 >> t4
