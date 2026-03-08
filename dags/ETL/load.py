import pandas as pd
import psycopg2
import os
from dotenv import load_dotenv
from psycopg2.extras import execute_batch

def load():
    load_dotenv()

    df = pd.read_csv("/opt/airflow/dags/Data/transformed.csv")

    # Convert timestamp column to datetime and remove timezone
    df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True).dt.tz_localize(None)

    conn = psycopg2.connect(
        dbname=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        host=os.getenv("POSTGRES_HOST"),
        port=os.getenv("POSTGRES_PORT")
    )

    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS etl_data (
            city TEXT,
            timestamp TIMESTAMP,
            temperature FLOAT,
            comfort_index FLOAT
        )
    """)

    # Insert rows in batch
    execute_batch(
        cur,
        """
        INSERT INTO etl_data (city, timestamp, temperature, comfort_index)
        VALUES (%s, %s, %s, %s)
        """,
        [(row["city"], row["timestamp"], float(row["temperature"]), float(row["comfort_index"])) 
         for _, row in df.iterrows()]
    )

    conn.commit()
    cur.close()
    conn.close()

    print("Data loaded into Postgres successfully.")