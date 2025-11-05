from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

from dags.data_fetcher import DataFetcher
from db_processor import DBProcessor
from towns_list import towns


def fetch_and_load():
	data_fetcher = DataFetcher(towns)
	data = data_fetcher.fetch_data()
	clean_data = data_fetcher.data_cleanup(data)
	aligned_data = data_fetcher.data_alignment(clean_data)
	
	data_loader = DBProcessor(aligned_data)
	data_loader.load_data()
	data_loader.client.close()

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
		task_id="fetch_and_load_data",
		python_callable=fetch_and_load,
	)
	
	run_etl
