
def api():

    import openmeteo_requests
    import pandas as pd
    import requests_cache
    from retry_requests import retry
    from sqlalchemy import create_engine
        # Setup the Open-Meteo API client with cache and retry on error


    # Make sure all required weather variables are listed here
    # The order of variables in hourly or daily is important to assign them correctly below
    # Setup the Open-Meteo API client with cache and retry on error
    cache_session = requests_cache.CachedSession('/tmp/cache', expire_after=3600)

    retry_session = retry(cache_session, retries = 5, backoff_factor = 0.2)
    openmeteo = openmeteo_requests.Client(session = retry_session)

    # Make sure all required weather variables are listed here
    # The order of variables in hourly or daily is important to assign them correctly below
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
    "latitude": 34.0522,
    "longitude": -118.2437,
    "hourly": ["temperature_2m", "relative_humidity_2m", "dew_point_2m", "apparent_temperature", "precipitation_probability", "precipitation", "rain", "showers", "snowfall", "snow_depth", "vapour_pressure_deficit", "et0_fao_evapotranspiration", "evapotranspiration", "visibility", "cloud_cover_high", "cloud_cover_low", "surface_pressure", "pressure_msl", "weather_code", "cloud_cover", "cloud_cover_mid", "temperature_80m", "wind_gusts_10m", "wind_direction_80m", "wind_direction_10m", "wind_speed_80m", "wind_speed_10m", "surface_temperature", "soil_temperature_0_to_10cm", "soil_temperature_10_to_40cm", "soil_temperature_40_to_100cm", "soil_temperature_100_to_200cm", "soil_moisture_0_to_10cm", "soil_moisture_10_to_40cm", "soil_moisture_100_to_200cm", "soil_moisture_40_to_100cm"],
    "models": "gfs_seamless",
    "timezone": "America/Los_Angeles",
    "forecast_days": 1,
    }
    responses = openmeteo.weather_api(url, params=params)

    # Process first location. Add a for-loop for multiple locations or weather models
    response = responses[0]
    print(f"Coordinates: {response.Latitude()}°N {response.Longitude()}°E")
    print(f"Elevation: {response.Elevation()} m asl")
    print(f"Timezone: {response.Timezone()}{response.TimezoneAbbreviation()}")
    print(f"Timezone difference to GMT+0: {response.UtcOffsetSeconds()}s")

    # Process hourly data. The order of variables needs to be the same as requested.
    hourly = response.Hourly()
    hourly_Latitude = response.Latitude()
    hourly_Longitude = response.Longitude()
    hourly_timezone = response.TimezoneAbbreviation()
    hourly_temperature_2m = hourly.Variables(0).ValuesAsNumpy()
    hourly_dew_point_2m = hourly.Variables(1).ValuesAsNumpy()
    hourly_relative_humidity_2m = hourly.Variables(2).ValuesAsNumpy()
    hourly_apparent_temperature = hourly.Variables(3).ValuesAsNumpy()
    hourly_precipitation = hourly.Variables(4).ValuesAsNumpy()
    hourly_rain = hourly.Variables(5).ValuesAsNumpy()
    hourly_showers = hourly.Variables(6).ValuesAsNumpy()
    hourly_snowfall = hourly.Variables(7).ValuesAsNumpy()
    hourly_snow_depth = hourly.Variables(8).ValuesAsNumpy()
    hourly_weather_code = hourly.Variables(9).ValuesAsNumpy()
    hourly_pressure_msl = hourly.Variables(10).ValuesAsNumpy()
    hourly_cloud_cover = hourly.Variables(11).ValuesAsNumpy()
    hourly_surface_pressure = hourly.Variables(12).ValuesAsNumpy()
    hourly_cloud_cover_low = hourly.Variables(13).ValuesAsNumpy()
    hourly_cloud_cover_mid = hourly.Variables(14).ValuesAsNumpy()
    hourly_cloud_cover_high = hourly.Variables(15).ValuesAsNumpy()
    hourly_visibility = hourly.Variables(16).ValuesAsNumpy()
    hourly_evapotranspiration = hourly.Variables(17).ValuesAsNumpy()
    hourly_et0_fao_evapotranspiration = hourly.Variables(18).ValuesAsNumpy()
    hourly_vapour_pressure_deficit = hourly.Variables(19).ValuesAsNumpy()
    hourly_temperature_80m = hourly.Variables(20).ValuesAsNumpy()
    hourly_wind_gusts_10m = hourly.Variables(21).ValuesAsNumpy()
    hourly_wind_direction_80m = hourly.Variables(22).ValuesAsNumpy()
    hourly_wind_direction_10m = hourly.Variables(23).ValuesAsNumpy()
    hourly_wind_speed_80m = hourly.Variables(24).ValuesAsNumpy()
    hourly_wind_speed_10m = hourly.Variables(25).ValuesAsNumpy()
    hourly_surface_temperature = hourly.Variables(26).ValuesAsNumpy()
    hourly_soil_temperature_0_to_10cm = hourly.Variables(27).ValuesAsNumpy()
    hourly_soil_temperature_10_to_40cm = hourly.Variables(28).ValuesAsNumpy()
    hourly_soil_temperature_40_to_100cm = hourly.Variables(29).ValuesAsNumpy()
    hourly_soil_moisture_0_to_10cm = hourly.Variables(30).ValuesAsNumpy()
    hourly_soil_temperature_100_to_200cm = hourly.Variables(31).ValuesAsNumpy()
    hourly_soil_moisture_10_to_40cm = hourly.Variables(32).ValuesAsNumpy()
    hourly_soil_moisture_40_to_100cm = hourly.Variables(33).ValuesAsNumpy()
    hourly_soil_moisture_100_to_200cm = hourly.Variables(34).ValuesAsNumpy()
    hourly_precipitation_probability = hourly.Variables(35).ValuesAsNumpy()

    hourly_data = {"date": pd.date_range(
    start = pd.to_datetime(hourly.Time(), unit = "s", utc = True),
    end = pd.to_datetime(hourly.TimeEnd(), unit = "s", utc = True),
    freq = pd.Timedelta(seconds = hourly.Interval()),
    inclusive  = "left"
    )}
    hourly_data['city'] = 'America/Los_Angeles'
    hourly_data['latitude'] = hourly_Latitude
    hourly_data['longitude'] =hourly_Longitude
    hourly_data['timezone'] =hourly_timezone.decode('utf-8')
    hourly_data["temperature_2m"] = hourly_temperature_2m
    hourly_data["dew_point_2m"] = hourly_dew_point_2m
    hourly_data["relative_humidity_2m"] = hourly_relative_humidity_2m
    hourly_data["apparent_temperature"] = hourly_apparent_temperature
    hourly_data["precipitation"] = hourly_precipitation
    hourly_data["rain"] = hourly_rain
    hourly_data["showers"] = hourly_showers
    hourly_data["snowfall"] = hourly_snowfall
    hourly_data["snow_depth"] = hourly_snow_depth
    hourly_data["weather_code"] = hourly_weather_code
    hourly_data["pressure_msl"] = hourly_pressure_msl
    hourly_data["cloud_cover"] = hourly_cloud_cover
    hourly_data["surface_pressure"] = hourly_surface_pressure
    hourly_data["cloud_cover_low"] = hourly_cloud_cover_low
    hourly_data["cloud_cover_mid"] = hourly_cloud_cover_mid
    hourly_data["cloud_cover_high"] = hourly_cloud_cover_high
    hourly_data["visibility"] = hourly_visibility
    hourly_data["evapotranspiration"] = hourly_evapotranspiration
    hourly_data["et0_fao_evapotranspiration"] = hourly_et0_fao_evapotranspiration
    hourly_data["vapour_pressure_deficit"] = hourly_vapour_pressure_deficit
    hourly_data["temperature_80m"] = hourly_temperature_80m
    hourly_data["wind_gusts_10m"] = hourly_wind_gusts_10m
    hourly_data["wind_direction_80m"] = hourly_wind_direction_80m
    hourly_data["wind_direction_10m"] = hourly_wind_direction_10m
    hourly_data["wind_speed_80m"] = hourly_wind_speed_80m
    hourly_data["wind_speed_10m"] = hourly_wind_speed_10m
    hourly_data["surface_temperature"] = hourly_surface_temperature
    hourly_data["soil_temperature_0_to_10cm"] = hourly_soil_temperature_0_to_10cm
    hourly_data["soil_temperature_10_to_40cm"] = hourly_soil_temperature_10_to_40cm
    hourly_data["soil_temperature_40_to_100cm"] = hourly_soil_temperature_40_to_100cm
    hourly_data["soil_moisture_0_to_10cm"] = hourly_soil_moisture_0_to_10cm
    hourly_data["soil_temperature_100_to_200cm"] = hourly_soil_temperature_100_to_200cm
    hourly_data["soil_moisture_10_to_40cm"] = hourly_soil_moisture_10_to_40cm
    hourly_data["soil_moisture_40_to_100cm"] = hourly_soil_moisture_40_to_100cm
    hourly_data["soil_moisture_100_to_200cm"] = hourly_soil_moisture_100_to_200cm
    hourly_data["precipitation_probability"] = hourly_precipitation_probability

    df = pd.DataFrame(data = hourly_data) 
        
    df['created_at'] = pd.to_datetime('now')

    # Kết nối đến container weather_postgres
    engine = create_engine("postgresql+psycopg2://wt:wt@weather-postgres:5432/weather_db")

    # Giả sử bạn có dataframe df
    df.to_sql('weather_data', engine, if_exists='append', index=False)

if __name__=='__main__':
    api()


