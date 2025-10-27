from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from datetime import datetime
import pandas as pd
from sqlalchemy import create_engine
from datetime import timedelta, timezone

def bronze():
    """Bronze layer ETL function for weather data"""
    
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

    spark.sql("CREATE DATABASE IF NOT EXISTS iceberg.metadata")
    spark.sql("CREATE DATABASE IF NOT EXISTS iceberg.bronze")

    if spark.catalog.tableExists("iceberg.metadata.etl_metadata") :
      last_load = spark.sql("SELECT last_load FROM iceberg.metadata.etl_metadata").collect()[0]['last_load']
    else:
       last_load = '1999-01-01 00:00:00'
       

    # Kết nối đến container weather_postgres
    engine = create_engine("postgresql+psycopg2://wt:wt@weather_postgres:5432/weather_db")

    # Giả sử bạn có dataframe df
    df = pd.read_sql(f"""SELECT * FROM weather_data where created_at > '{last_load}'""", engine)

    # Check if dataframe is empty
    if df.empty:
        print("No new data found")
        return

    # Get the latest created_at from the dataframe
    last_load = df['created_at'].max()

    row_count = len(df)
    updated_at = datetime.now()

    print(f"Processing {row_count} records")

    # Create ETL metadata
    df_etl_metadata = pd.DataFrame({
        'last_load': [last_load],
        'updated_at': [updated_at]
    })

    # Convert to Spark DataFrames
    df_etl = spark.createDataFrame(df_etl_metadata)
    df_spark = spark.createDataFrame(df)
    df_spark = df_spark.withColumn("current_date", current_timestamp())

    # Write to Iceberg tables
    df_etl.writeTo("iceberg.metadata.etl_metadata").createOrReplace()
    
    if spark.catalog.tableExists("iceberg.bronze.weather_data") :
        df_spark.writeTo("iceberg.bronze.weather_data").append()
    else :
        df_spark.writeTo("iceberg.bronze.weather_data").createOrReplace()


    print("Data processing completed successfully")
    
    spark.stop()

# Run the function if this file is executed directly
if __name__ == "__main__":
    bronze()
