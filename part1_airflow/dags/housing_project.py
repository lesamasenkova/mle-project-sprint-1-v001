from datetime import datetime, timezone
from uuid import uuid5, NAMESPACE_URL

import pandas as pd
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import text
from housing_rules import clean

# Set the search_path in the Airflow connection if the tables are outside public.
JOIN = """
SELECT f.id AS flat_id, f.building_id, f.price, f.total_area, f.kitchen_area,
       f.living_area, f.floor, f.rooms, f.studio, f.is_apartment,
       b.build_year, b.building_type_int, b.latitude, b.longitude,
       b.ceiling_height, b.flats_count, b.floors_total, b.has_elevator
FROM flats f LEFT JOIN buildings b ON b.id = f.building_id
"""
def engine():
    return PostgresHook(postgres_conn_id="housing_project_db").get_sqlalchemy_engine()

def stage():
    return "hp_stage_" + uuid5(NAMESPACE_URL, get_current_context()["run_id"]).hex

settings = dict(start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
                schedule_interval=None, catchup=False, max_active_runs=1)

@dag(dag_id="housing_collect", **settings)
def collect_dag():
    @task
    def create_table():
        with engine().begin() as db:
            db.execute(text("CREATE TABLE IF NOT EXISTS hp_raw AS " + JOIN + " WITH NO DATA"))

    @task
    def extract():
        with engine().begin() as db:
            db.execute(text(f"DROP TABLE IF EXISTS {stage()}"))
            db.execute(text(f"CREATE TABLE {stage()} AS " + JOIN))
            count = db.execute(text("SELECT count(*) FROM flats")).scalar()
            if not count:
                raise ValueError("Empty flats table")
            return count

    @task
    def transform(expected):
        # Transformation is pushed down into the extraction JOIN. Validate its grain.
        with engine().begin() as db:
            count = db.execute(text(f"SELECT count(*) FROM {stage()}")).scalar()
            if count != expected:
                raise ValueError("Join multiplied flat rows")
    @task
    def load():
        with engine().begin() as db:
            db.execute(text("TRUNCATE hp_raw"))
            db.execute(text(f"INSERT INTO hp_raw SELECT * FROM {stage()}"))
            db.execute(text(f"DROP TABLE {stage()}"))
    result = extract()
    create_table() >> result
    transform(result) >> load()

@dag(dag_id="housing_clean", **settings)
def cleaning_dag():
    @task
    def clean_and_load():
        with engine().begin() as db:
            raw = pd.read_sql_query(text("SELECT * FROM hp_raw"), db)
            cleaned = clean(raw)
            if cleaned.empty:
                raise ValueError("Empty result")
            db.execute(text("CREATE TABLE IF NOT EXISTS hp_clean (LIKE hp_raw)"))
            db.execute(text("TRUNCATE hp_clean"))
            cleaned.to_sql("hp_clean", db, if_exists="append", index=False, chunksize=1000)
            print(f"Rows before: {len(raw)}, after: {len(cleaned)}")
    clean_and_load()

collect_dag()
cleaning_dag()
