import openmeteo_requests

import pandas as pd
import requests_cache
from retry_requests import retry
import sqlite3

cache_session = requests_cache.CachedSession('.cache', expire_after = -1)
retry_session = retry(cache_session, retries = 5, backoff_factor = 0.2)
openmeteo = openmeteo_requests.Client(session = retry_session)

# Make sure all required weather variables are listed here
# The order of variables in hourly or daily is important to assign them correctly below
url = "https://archive-api.open-meteo.com/v1/archive"
params = {
	"latitude": 28.64,
    "longitude": 77.21,
	"start_date": "2000-01-01",
	"end_date": "2009-12-31",
	"hourly": ["temperature_2m", "relative_humidity_2m", "dew_point_2m", "apparent_temperature", "precipitation", "rain", "snowfall", "snow_depth", "soil_temperature_0_to_7cm", "soil_temperature_7_to_28cm", "soil_temperature_28_to_100cm", "soil_temperature_100_to_255cm", "soil_moisture_0_to_7cm", "soil_moisture_7_to_28cm", "soil_moisture_28_to_100cm", "soil_moisture_100_to_255cm", "weather_code", "pressure_msl", "surface_pressure", "cloud_cover", "cloud_cover_low", "cloud_cover_mid", "cloud_cover_high", "et0_fao_evapotranspiration", "vapour_pressure_deficit", "wind_speed_10m", "wind_speed_100m", "wind_direction_10m", "wind_direction_100m", "wind_gusts_10m", "shortwave_radiation", "direct_radiation", "diffuse_radiation", "direct_normal_irradiance", "global_tilted_irradiance", "terrestrial_radiation"],
	"timezone": "Asia/Kolkata",
}

responses = openmeteo.weather_api(url, params = params)

# Process first location. Add a for-loop for multiple locations or weather models
response = responses[0]
print(f"Coordinates: {response.Latitude()}°N {response.Longitude()}°E")
print(f"Elevation: {response.Elevation()} m asl")
print(f"Timezone: {response.Timezone()}{response.TimezoneAbbreviation()}")
print(f"Timezone difference to GMT+0: {response.UtcOffsetSeconds()}s")

latitude = response.Latitude()
longitude = response.Longitude()
elevation = response.Elevation()

# Process hourly data. The order of variables needs to be the same as requested.
hourly = response.Hourly()
hourly_temperature_2m = hourly.Variables(0).ValuesAsNumpy()
hourly_relative_humidity_2m = hourly.Variables(1).ValuesAsNumpy()
hourly_dew_point_2m = hourly.Variables(2).ValuesAsNumpy()
hourly_apparent_temperature = hourly.Variables(3).ValuesAsNumpy()
hourly_precipitation = hourly.Variables(4).ValuesAsNumpy()
hourly_rain = hourly.Variables(5).ValuesAsNumpy()
hourly_snowfall = hourly.Variables(6).ValuesAsNumpy()
hourly_snow_depth = hourly.Variables(7).ValuesAsNumpy()
hourly_soil_temperature_0_to_7cm = hourly.Variables(8).ValuesAsNumpy()
hourly_soil_temperature_7_to_28cm = hourly.Variables(9).ValuesAsNumpy()
hourly_soil_temperature_28_to_100cm = hourly.Variables(10).ValuesAsNumpy()
hourly_soil_temperature_100_to_255cm = hourly.Variables(11).ValuesAsNumpy()
hourly_soil_moisture_0_to_7cm = hourly.Variables(12).ValuesAsNumpy()
hourly_soil_moisture_7_to_28cm = hourly.Variables(13).ValuesAsNumpy()
hourly_soil_moisture_28_to_100cm = hourly.Variables(14).ValuesAsNumpy()
hourly_soil_moisture_100_to_255cm = hourly.Variables(15).ValuesAsNumpy()
hourly_weather_code = hourly.Variables(16).ValuesAsNumpy()
hourly_pressure_msl = hourly.Variables(17).ValuesAsNumpy()
hourly_surface_pressure = hourly.Variables(18).ValuesAsNumpy()
hourly_cloud_cover = hourly.Variables(19).ValuesAsNumpy()
hourly_cloud_cover_low = hourly.Variables(20).ValuesAsNumpy()
hourly_cloud_cover_mid = hourly.Variables(21).ValuesAsNumpy()
hourly_cloud_cover_high = hourly.Variables(22).ValuesAsNumpy()
hourly_et0_fao_evapotranspiration = hourly.Variables(23).ValuesAsNumpy()
hourly_vapour_pressure_deficit = hourly.Variables(24).ValuesAsNumpy()
hourly_wind_speed_10m = hourly.Variables(25).ValuesAsNumpy()
hourly_wind_speed_100m = hourly.Variables(26).ValuesAsNumpy()
hourly_wind_direction_10m = hourly.Variables(27).ValuesAsNumpy()
hourly_wind_direction_100m = hourly.Variables(28).ValuesAsNumpy()
hourly_wind_gusts_10m = hourly.Variables(29).ValuesAsNumpy()
hourly_shortwave_radiation = hourly.Variables(30).ValuesAsNumpy()
hourly_direct_radiation = hourly.Variables(31).ValuesAsNumpy()
hourly_diffuse_radiation = hourly.Variables(32).ValuesAsNumpy()
hourly_direct_normal_irradiance = hourly.Variables(33).ValuesAsNumpy()
hourly_global_tilted_irradiance = hourly.Variables(34).ValuesAsNumpy()
hourly_terrestrial_radiation = hourly.Variables(35).ValuesAsNumpy()

hourly_data = {
	"date": pd.date_range(
		start = pd.to_datetime(hourly.Time(), unit = "s", utc = True),
		end =  pd.to_datetime(hourly.TimeEnd(), unit = "s", utc = True),
		freq = pd.Timedelta(seconds = hourly.Interval()),
		inclusive = "left"
	).tz_convert(response.Timezone().decode())
}


hourly_data["temperature_2m"] = hourly_temperature_2m
hourly_data["relative_humidity_2m"] = hourly_relative_humidity_2m
hourly_data["dew_point_2m"] = hourly_dew_point_2m
hourly_data["apparent_temperature"] = hourly_apparent_temperature
hourly_data["precipitation"] = hourly_precipitation
hourly_data["rain"] = hourly_rain
hourly_data["snowfall"] = hourly_snowfall
hourly_data["snow_depth"] = hourly_snow_depth
hourly_data["soil_temperature_0_to_7cm"] = hourly_soil_temperature_0_to_7cm
hourly_data["soil_temperature_7_to_28cm"] = hourly_soil_temperature_7_to_28cm
hourly_data["soil_temperature_28_to_100cm"] = hourly_soil_temperature_28_to_100cm
hourly_data["soil_temperature_100_to_255cm"] = hourly_soil_temperature_100_to_255cm
hourly_data["soil_moisture_0_to_7cm"] = hourly_soil_moisture_0_to_7cm
hourly_data["soil_moisture_7_to_28cm"] = hourly_soil_moisture_7_to_28cm
hourly_data["soil_moisture_28_to_100cm"] = hourly_soil_moisture_28_to_100cm
hourly_data["soil_moisture_100_to_255cm"] = hourly_soil_moisture_100_to_255cm
hourly_data["weather_code"] = hourly_weather_code
hourly_data["pressure_msl"] = hourly_pressure_msl
hourly_data["surface_pressure"] = hourly_surface_pressure
hourly_data["cloud_cover"] = hourly_cloud_cover
hourly_data["cloud_cover_low"] = hourly_cloud_cover_low
hourly_data["cloud_cover_mid"] = hourly_cloud_cover_mid
hourly_data["cloud_cover_high"] = hourly_cloud_cover_high
hourly_data["et0_fao_evapotranspiration"] = hourly_et0_fao_evapotranspiration
hourly_data["vapour_pressure_deficit"] = hourly_vapour_pressure_deficit
hourly_data["wind_speed_10m"] = hourly_wind_speed_10m
hourly_data["wind_speed_100m"] = hourly_wind_speed_100m
hourly_data["wind_direction_10m"] = hourly_wind_direction_10m
hourly_data["wind_direction_100m"] = hourly_wind_direction_100m
hourly_data["wind_gusts_10m"] = hourly_wind_gusts_10m
hourly_data["shortwave_radiation"] = hourly_shortwave_radiation
hourly_data["direct_radiation"] = hourly_direct_radiation
hourly_data["diffuse_radiation"] = hourly_diffuse_radiation
hourly_data["direct_normal_irradiance"] = hourly_direct_normal_irradiance
hourly_data["global_tilted_irradiance"] = hourly_global_tilted_irradiance
hourly_data["terrestrial_radiation"] = hourly_terrestrial_radiation

hourly_data["latitude"] = latitude
hourly_data["longitude"] = longitude
hourly_data["elevation"] = elevation
hourly_data["ingestion_time"] = pd.Timestamp.now(tz = "Asia/Kolkata")

hourly_dataframe = pd.DataFrame(data = hourly_data)
print("\nHourly data\n", hourly_dataframe.head())



# Creating a SQLite database and storing the hourly data into a table

with sqlite3.connect("./databases/historical_weather_data.db") as conn:
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS delhi_2000_2010_hourly (
            date TIMESTAMP,
            temperature_2m FLOAT,
            relative_humidity_2m FLOAT,
            dew_point_2m FLOAT,
            apparent_temperature FLOAT,
            precipitation FLOAT,
            rain FLOAT,
            snowfall FLOAT,
            snow_depth FLOAT,
            soil_temperature_0_to_7cm FLOAT,
            soil_temperature_7_to_28cm FLOAT,
            soil_temperature_28_to_100cm FLOAT,
            soil_temperature_100_to_255cm FLOAT,
            soil_moisture_0_to_7cm FLOAT,
            soil_moisture_7_to_28cm FLOAT,
            soil_moisture_28_to_100cm FLOAT,
            soil_moisture_100_to_255cm FLOAT,
            weather_code INTEGER,
            pressure_msl FLOAT,
            surface_pressure FLOAT,
            cloud_cover FLOAT,
            cloud_cover_low FLOAT,
            cloud_cover_mid FLOAT,
            cloud_cover_high FLOAT,
            et0_fao_evapotranspiration FLOAT,
            vapour_pressure_deficit FLOAT,
            wind_speed_10m FLOAT,
            wind_speed_100m FLOAT,
            wind_direction_10m FLOAT,
            wind_direction_100m FLOAT,
            wind_gusts_10m FLOAT,
            shortwave_radiation FLOAT,
            direct_radiation FLOAT,
            diffuse_radiation FLOAT,
            direct_normal_irradiance FLOAT,
            global_tilted_irradiance FLOAT,
            terrestrial_radiation FLOAT,
            latitude FLOAT,
            longitude FLOAT,
            elevation FLOAT,
            ingestion_time TIMESTAMP
        )
    """)

print("\nTable created. Storing hourly data into SQLite database...")

hourly_dataframe.to_sql("delhi_2000_2010_hourly", conn, if_exists="append", index=False)

print("Data stored successfully in SQLite database.")

conn.close()
