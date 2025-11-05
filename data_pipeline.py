from pipelines.weather_collector import WeatherCollector
from pipelines.database_handler import DatabaseHandler
import logging

from pipelines.city_coordinates import towns

logger = logging.getLogger(__name__)

if __name__ == "__main__":
	# Fetch Data
	collector = WeatherCollector(towns=towns)
	data = collector.collect_weather_data()
	clean_data = collector.sanitize_measurements(data)
	aligned_data = collector.structure_readings(clean_data)
	
	# Loading Data
	handler = DatabaseHandler(aligned_data)
	handler.persist_records()
	# mesurement_by_town = handler.get_measurements_by_town("nairobi", datetime(2025,10,13, 1),  datetime(2025,10,15, 23))
	handler.client.close()
