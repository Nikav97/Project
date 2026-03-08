import requests
import openmeteo_requests
import requests_cache
from retry_requests import retry
import pandas as pd
import os

CITIES = ['Priboj', 'Prijepolje', 'Nova Varos']


def get_coordinates(city: str):
    url = "https://geocoding-api.open-meteo.com/v1/search"

    params = {
        "name": city,
        "count": 1,
        "language": "en",
        "format": "json"
    }

    response = requests.get(url, params=params)
    response.raise_for_status()
    data = response.json()

    if "results" in data and len(data["results"]) > 0:
        lat = data["results"][0]["latitude"]
        lon = data["results"][0]["longitude"]
        return lat, lon

    print(f"No coordinates found for {city}")
    return None, None


def extract():
    records = []
    url = "https://api.open-meteo.com/v1/forecast"

    cache_session = requests_cache.CachedSession('.cache', expire_after=3600)
    retry_session = retry(cache_session, retries=5, backoff_factor=0.2)
    openmeteo = openmeteo_requests.Client(session=retry_session)

    for city in CITIES:

        lat, lon = get_coordinates(city)

        if lat is None or lon is None:
            continue

        params = {
            "latitude": lat,
            "longitude": lon,
            "hourly": "temperature_2m"
        }

        responses = openmeteo.weather_api(url, params=params)
        response = responses[0]

        hourly = response.Hourly()
        hourly_temperature = hourly.Variables(0).ValuesAsNumpy()

        df = pd.DataFrame({
            "timestamp": pd.date_range(
                start=pd.to_datetime(hourly.Time(), unit="s", utc=True),
                end=pd.to_datetime(hourly.TimeEnd(), unit="s", utc=True),
                freq=pd.Timedelta(seconds=hourly.Interval()),
                inclusive="left"
            ),
            "temperature": hourly_temperature
        })

        df["city"] = city
        records.append(df)

    if not records:
        raise ValueError("No data extracted")

    final_df = pd.concat(records)

    os.makedirs("/opt/airflow/dags/Data", exist_ok=True)
    final_df.to_csv("/opt/airflow/dags/Data/extracted.csv", index=False)

    print("Data extracted successfully.")