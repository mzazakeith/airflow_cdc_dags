from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

from pipelines.weather_collector import WeatherCollector
from pipelines.database_handler import DatabaseHandler
from pipelines.city_coordinates import towns


def extract_and_transform():
	collector = WeatherCollector(towns)
	data = collector.collect_weather_data()
	clean_data = collector.sanitize_measurements(data)
	aligned_data = collector.structure_readings(clean_data)
	
	handler = DatabaseHandler(aligned_data)
	handler.persist_records()
	handler.client.close()

default_args = {
	"owner": "aineah",
	"depends_on_past": False,
	"email_on_failure": False,
	"email_on_retry": False,
	"retries": 1,
	"retry_delay": timedelta(minutes=5),
}

with DAG(
		dag_id="air_quality_pipeline",
		description="ETL pipeline for air quality data → MongoDB → Debezium → Kafka → Cassandra",
		default_args=default_args,
		start_date=datetime(2025, 10, 20),
		schedule="@hourly",
		catchup=False,
		tags=["air_quality", "etl", "cdc"],
) as dag:
	
	run_etl = PythonOperator(
		task_id="extract_and_transform_data",
		python_callable=extract_and_transform,
	)
	
	run_etl
