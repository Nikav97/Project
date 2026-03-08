# import os
# from datetime import datetime
# from dotenv import load_dotenv

# # Modern TaskFlow API imports
# from airflow.decorators import dag, task

# # Import your ETL extract function
# from ETL.extract import extract as extract_fn

# from ETL.transform import transform 

# from ETL.load import load 
# # Load environment variables from .env
# load_dotenv()

# # Paths for storing CSV files inside the DAGs folder
# DATA_DIR = os.path.join(os.path.dirname(__file__), "Data")
# EXTRACTED_CSV = os.path.join(DATA_DIR, "extracted.csv")

# # Default arguments for DAG
# default_args = {
#     "owner": "airflow"
# }

# @dag(
#     dag_id="weather_etl_taskflow",
#     start_date=datetime(2024, 1, 1),
#     schedule="@daily",
#     catchup=False,
#     default_args=default_args,
#     tags=["etl", "weather"],
# )
# def weather_etl():

#     @task()
#     def extract_task():
#         """Extract weather data for multiple cities and save to CSV."""
#         os.makedirs(DATA_DIR, exist_ok=True)  # ensure folder exists
#         extract_fn()  # calls your existing extract.py function
#         return EXTRACTED_CSV

    

#     @task()
#     def transform_task(extracted_file):
#         print("Transformacija podataka")
#         transform()
#         return "/opt/airflow/dags/Data/transformed.csv"
    
#     @task()
#     def load_task(transformation):
#         load()

#     extracted_file = extract_task()  # task instance
#     transformation=transform_task(extracted_file)
#     load_task(transformation)

# # Instantiate the DAG
# weather_etl()

import os
from datetime import datetime
from dotenv import load_dotenv
from airflow.decorators import dag, task
# Import your ETL modules
from ETL.extract import extract as extract_fn
from ETL.transform import transform
from ETL.load import load

# Load environment variables from .env
load_dotenv()

# Paths for storing CSV files inside the DAGs folder
DATA_DIR = os.path.join(os.path.dirname(__file__), "Data")
EXTRACTED_CSV = os.path.join(DATA_DIR, "extracted.csv")
TRANSFORMED_CSV = os.path.join(DATA_DIR, "transformed.csv")

# Default arguments for DAG
default_args = {
    "owner": "airflow"
}

@dag(
    dag_id="weather_etl_taskflow",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    tags=["etl", "weather"],
)
def weather_etl():

    @task()
    def extract_task():
        """Extract weather data for multiple cities and save to CSV."""
        os.makedirs(DATA_DIR, exist_ok=True)  # ensure folder exists
        extract_fn()  # calls your existing extract.py function
        return EXTRACTED_CSV  # XCom push

    @task()
    def transform_task():
        """Transform extracted data and return transformed CSV path."""
        transform()
        return TRANSFORMED_CSV  # XCom push

    @task()
    def load_task():
        """Load transformed data into Postgres."""
        load()
        print("Load task completed")

    # Task dependencies
    t1 = extract_task()
    t2 = transform_task()
    t3 = load_task()
    t1 >> t2 >> t3
# Instantiate the DAG
weather_etl()