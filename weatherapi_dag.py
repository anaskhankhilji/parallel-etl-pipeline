from airflow import DAG
from datetime import timedelta, datetime
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import TaskGroup
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator

import json
import pandas as pd
import boto3
from airflow.providers.postgres.hooks.postgres import PostgresHook


# ------------------ Helper ------------------
def kelvin_to_fahrenheit(temp_in_kelvin):
    return round((temp_in_kelvin - 273.15) * (9/5) + 32, 3)


# ------------------ Transform ------------------
def transform_load_data(ti, **context):
    data = ti.xcom_pull(task_ids="group_a.extract_weather")

    if not data:
        raise ValueError("No data received from extract_weather")

    transformed_data = {
        "city": data["name"],
        "description": data["weather"][0]["description"],
        "temperature_farenheit": kelvin_to_fahrenheit(data["main"]["temp"]),
        "feels_like_farenheit": kelvin_to_fahrenheit(data["main"]["feels_like"]),
        "minimun_temp_farenheit": kelvin_to_fahrenheit(data["main"]["temp_min"]),
        "maximum_temp_farenheit": kelvin_to_fahrenheit(data["main"]["temp_max"]),
        "pressure": data["main"]["pressure"],
        "humidity": data["main"]["humidity"],
        "wind_speed": data["wind"]["speed"],
        "time_of_record": datetime.utcfromtimestamp(data["dt"] + data["timezone"]),
        "sunrise_local_time": datetime.utcfromtimestamp(data["sys"]["sunrise"] + data["timezone"]),
        "sunset_local_time": datetime.utcfromtimestamp(data["sys"]["sunset"] + data["timezone"]),
    }

    df = pd.DataFrame([transformed_data])
    df.to_csv("/tmp/current_weather_data.csv", index=False, header=False)


# ------------------ Load Weather ------------------
def load_weather():
    hook = PostgresHook(postgres_conn_id="postgres_conn")

    hook.copy_expert(
        sql="""
            COPY weather_data 
            FROM STDIN 
            WITH CSV DELIMITER ','
        """,
        filename="/tmp/current_weather_data.csv"
    )


# ------------------ Load S3 → Postgres ------------------
def load_s3_to_postgres():
    bucket = "weather-data-api-um"
    key = "us_city.csv"
    local_file = "/tmp/us_city.csv"

    s3 = boto3.client("s3")
    s3.download_file(bucket, key, local_file)

    hook = PostgresHook(postgres_conn_id="postgres_conn")

    hook.copy_expert(
        sql="""
            COPY city_look_up 
            FROM STDIN 
            WITH CSV HEADER DELIMITER ','
        """,
        filename=local_file
    )


# ------------------ Save joined data to S3 ------------------
def save_joined_data_s3(ti, **context):
    data = ti.xcom_pull(task_ids="task_join_data")

    if not data:
        raise ValueError("No joined data received")

    df = pd.DataFrame(
        data,
        columns=[
            "city",
            "description",
            "temperature_farenheit",
            "feels_like_farenheit",
            "minimun_temp_farenheit",
            "maximum_temp_farenheit",
            "pressure",
            "humidity",
            "wind_speed",
            "time_of_record",
            "sunrise_local_time",
            "sunset_local_time",
            "state",
            "census_2020",
            "land_area_sq_mile_2020",
        ],
    )

    file_path = "/tmp/joined_weather_data.csv"
    df.to_csv(file_path, index=False)

    s3 = boto3.client("s3")
    s3.upload_file(file_path, "weather-data-api-um", "joined_weather_data.csv")


# ------------------ DAG Config ------------------
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2023, 1, 8),
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


with DAG(
    dag_id="weather_dag_2",
    default_args=default_args,
    schedule="@daily",
    catchup=False,
) as dag:

    start_pipeline = EmptyOperator(task_id="start")
    end_pipeline = EmptyOperator(task_id="end")

    # ------------------ GROUP A ------------------
    with TaskGroup(group_id="group_a") as group_a:

        create_city_table = SQLExecuteQueryOperator(
            task_id="create_city_table",
            conn_id="postgres_conn",
            sql="""
                CREATE TABLE IF NOT EXISTS city_look_up (
                    city TEXT,
                    state TEXT,
                    census_2020 NUMERIC,
                    land_area_sq_mile_2020 NUMERIC
                );
            """,
        )

        truncate_city = SQLExecuteQueryOperator(
            task_id="truncate_city",
            conn_id="postgres_conn",
            sql="TRUNCATE TABLE city_look_up;",
        )

        load_city_s3 = PythonOperator(
            task_id="load_s3_to_postgres",
            python_callable=load_s3_to_postgres,
        )

        create_weather_table = SQLExecuteQueryOperator(
            task_id="create_weather_table",
            conn_id="postgres_conn",
            sql="""
                CREATE TABLE IF NOT EXISTS weather_data (
                    city TEXT,
                    description TEXT,
                    temperature_farenheit NUMERIC,
                    feels_like_farenheit NUMERIC,
                    minimun_temp_farenheit NUMERIC,
                    maximum_temp_farenheit NUMERIC,
                    pressure NUMERIC,
                    humidity NUMERIC,
                    wind_speed NUMERIC,
                    time_of_record TIMESTAMP,
                    sunrise_local_time TIMESTAMP,
                    sunset_local_time TIMESTAMP
                );
            """,
        )

        api_ready = HttpSensor(
            task_id="api_ready",
            http_conn_id="weathermap_api",
            endpoint="/data/2.5/weather?q=houston&APPID=b2d4856537a5bfef1908f524eacb15fe",
        )

        extract_weather = HttpOperator(
            task_id="extract_weather",
            http_conn_id="weathermap_api",
            endpoint="/data/2.5/weather?q=houston&APPID=b2d4856537a5bfef1908f524eacb15fe",
            method="GET",
            response_filter=lambda r: json.loads(r.text),
            log_response=True,
        )

        transform_weather = PythonOperator(
            task_id="transform_weather",
            python_callable=transform_load_data,
        )

        load_weather_task = PythonOperator(
            task_id="load_weather",
            python_callable=load_weather,
        )

        create_city_table >> truncate_city >> load_city_s3
        create_weather_table >> api_ready >> extract_weather >> transform_weather >> load_weather_task

    # ------------------ JOIN ------------------
    join_data = SQLExecuteQueryOperator(
        task_id="task_join_data",
        conn_id="postgres_conn",
        sql="""
            SELECT 
                w.city,
                description,
                temperature_farenheit,
                feels_like_farenheit,
                minimun_temp_farenheit,
                maximum_temp_farenheit,
                pressure,
                humidity,
                wind_speed,
                time_of_record,
                sunrise_local_time,
                sunset_local_time,
                state,
                census_2020,
                land_area_sq_mile_2020
            FROM weather_data w
            INNER JOIN city_look_up c
            ON w.city = c.city;
        """,
    )

    upload_joined = PythonOperator(
        task_id="upload_joined_to_s3",
        python_callable=save_joined_data_s3,
    )

    # ------------------ FLOW ------------------
    start_pipeline >> group_a >> join_data >> upload_joined >> end_pipeline