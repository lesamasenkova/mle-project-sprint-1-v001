import os
from pathlib import Path
import pandas as pd
from sqlalchemy.engine import URL; from sqlalchemy import create_engine, text
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[2] / ".env")
url = URL.create("postgresql+psycopg2", username=os.environ["DB_DESTINATION_USER"],
                 password=os.environ["DB_DESTINATION_PASSWORD"], host=os.environ["DB_DESTINATION_HOST"],
                 port=int(os.environ["DB_DESTINATION_PORT"]), database=os.environ["DB_DESTINATION_NAME"])
with create_engine(url).connect() as conn:
    frame = pd.read_sql_query(text("SELECT * FROM hp_clean ORDER BY flat_id"), conn)
if frame.empty:
    raise ValueError("Empty hp_clean")
Path("data").mkdir(exist_ok=True)
frame.to_csv("data/clean.csv", index=False)
