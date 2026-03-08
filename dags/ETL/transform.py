import pandas as pd
import os


def transform():

    input_path = "/opt/airflow/dags/Data/extracted.csv"
    output_path = "/opt/airflow/dags/Data/transformed.csv"


    if not os.path.exists(input_path):
        raise FileNotFoundError("Extracted file not found")

    df = pd.read_csv(input_path)

    # Example transformation
    df["comfort_index"] = df["temperature"] - (0.05 * (df.index % 100))

    df.to_csv(output_path, index=False)

    print("Data transformed successfully.")