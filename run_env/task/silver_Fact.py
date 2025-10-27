from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql import functions as F ,Window

def silver_Fact():
    spark = (
        SparkSession.builder
        .appName("Spark-Iceberg-MinIO")
        .config("spark.jars.packages",
                "org.apache.iceberg:iceberg-spark-runtime-3.3_2.12:1.5.2,"
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.262")
        
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.iceberg.type", "hive")  # CHỈ DÙNG HIVE
        .config("spark.sql.catalog.iceberg.uri", "thrift://hive-metastore:9083")  # Từ host
        .config("spark.sql.catalog.iceberg.warehouse", "s3a://datalake")
        
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minio_access_key")
        .config("spark.hadoop.fs.s3a.secret.key", "minio_secret_key")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )

    df_bronze = spark.read.format("iceberg").load("iceberg.bronze.weather_data")

########################Fact_Weather_conditions##################
    weather_conditions_silver = df_bronze.select('date','latitude','longitude','weather_code','temperature_2m','temperature_80m','apparent_temperature','dew_point_2m','relative_humidity_2m','pressure_msl','surface_pressure','cloud_cover','cloud_cover_low','cloud_cover_mid','cloud_cover_high','visibility','evapotranspiration','et0_fao_evapotranspiration','current_date')
    weather_conditions_silver=weather_conditions_silver.withColumn('weather_code',col('weather_code').cast('int'))

    code=spark.read.format('csv')\
                        .option('header',True)\
                    .option('inferSchema',True)\
                        .option('multiLine',False)\
                        .load("/opt/airflow/data/weather_code.csv")
                        
    weather_conditions_silver=weather_conditions_silver.join(code,weather_conditions_silver.weather_code==code.code,'left').drop('code')
    
    window = Window.partitionBy("date", "latitude", "longitude").orderBy(F.desc("current_date"))
    weather_conditions_silver = (
        weather_conditions_silver.withColumn("rn", F.row_number().over(window))
                .filter(F.col("rn") == 1)
                .drop("rn")
    )
    
    weather_conditions_silver.createOrReplaceTempView("src")

    if (spark.catalog.tableExists("iceberg.silver.Fact_weather_conditions")):
        spark.sql("""
            MERGE INTO iceberg.silver.Fact_weather_conditions AS tgt
            USING src 
            ON tgt.date = src.date AND tgt.latitude = src.latitude AND tgt.longitude = src.longitude
            WHEN MATCHED AND src.current_date > tgt.current_date THEN
            UPDATE SET *
            WHEN NOT MATCHED THEN
            INSERT *
        """)
    else :
        spark.sql("CREATE DATABASE IF NOT EXISTS iceberg.silver")
        weather_conditions_silver.writeTo("iceberg.silver.Fact_weather_conditions").create()


########################Fact_Wind########################

    wind_silver=df_bronze.select('date','latitude','longitude','wind_speed_10m','wind_speed_80m','wind_direction_10m','wind_direction_80m','wind_gusts_10m','current_date')
    
    wind_silver = (
        wind_silver.withColumn("rn", F.row_number().over(window))
                .filter(F.col("rn") == 1)
                .drop("rn")
    )
    
    wind_silver.createOrReplaceTempView("src")
    if (spark.catalog.tableExists("iceberg.silver.Fact_wind")):
        spark.sql("""
            MERGE INTO iceberg.silver.Fact_wind AS tgt
            USING src 
            ON tgt.date = src.date AND tgt.latitude = src.latitude AND tgt.longitude = src.longitude
            WHEN MATCHED AND src.current_date > tgt.current_date THEN
            UPDATE SET *
            WHEN NOT MATCHED THEN
            INSERT *
        """)
    else :
        spark.sql("CREATE DATABASE IF NOT EXISTS iceberg.silver")
        wind_silver.writeTo("iceberg.silver.Fact_wind").create()
        
        
########################Fact_Soil########################

    soil_silver = df_bronze.select('date','latitude','longitude','soil_moisture_10_to_40cm','soil_moisture_40_to_100cm','soil_moisture_100_to_200cm','soil_temperature_0_to_10cm','soil_temperature_10_to_40cm','soil_temperature_40_to_100cm','current_date')
    
    soil_silver = (
    soil_silver.withColumn("rn", F.row_number().over(window))
            .filter(F.col("rn") == 1)
            .drop("rn")
            ) 
    
    soil_silver.createOrReplaceTempView("src")
    if (spark.catalog.tableExists("iceberg.silver.Fact_soil")):
        spark.sql("""
            MERGE INTO iceberg.silver.Fact_soil AS tgt
            USING src 
            ON tgt.date = src.date AND tgt.latitude = src.latitude AND tgt.longitude = src.longitude
            WHEN MATCHED AND src.current_date > tgt.current_date THEN
            UPDATE SET *
            WHEN NOT MATCHED THEN
            INSERT *
        """)
    else :
        spark.sql("CREATE DATABASE IF NOT EXISTS iceberg.silver")
        soil_silver.writeTo("iceberg.silver.Fact_soil").create()

    spark.stop()
    
if __name__=='__main__':
    silver_Fact()