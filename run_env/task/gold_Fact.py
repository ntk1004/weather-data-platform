from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql import functions as F
from pyspark.sql import Window

def gold_Fact():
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

    fact_columms=[['weather_code','description','temperature_2m','temperature_80m','apparent_temperature','dew_point_2m','relative_humidity_2m','pressure_msl','surface_pressure','cloud_cover','cloud_cover_low','cloud_cover_mid','cloud_cover_high','visibility','evapotranspiration','et0_fao_evapotranspiration','current_date']
                ,['wind_speed_10m','wind_speed_80m','wind_direction_10m','wind_direction_80m','wind_gusts_10m','current_date'],
                ['soil_moisture_10_to_40cm','soil_moisture_40_to_100cm','soil_moisture_100_to_200cm','soil_temperature_0_to_10cm','soil_temperature_10_to_40cm','soil_temperature_40_to_100cm','current_date']]

    src=['Fact_weather_conditions','Fact_wind','Fact_soil']

    Dimensions = [
                {
                    'table':'Dim_Date',
                    'alias':'DimDate',
                    'join_key':[('date','date')]
                },
                {
                'table':'Dim_Location',
                'alias':'DimLocation',
                    'join_key':[('latitude','latitude'),('longitude','longitude')]   
                }
            ]

    def generate_fact_query_incremental(Dimensions,fact_columns):
        fact_alias = 'f'
        join_clause = []
        select_clause = [f"{fact_alias}.{col}" for col in fact_columns]
        for dim in Dimensions:
            dim_table = dim['table']
            dim_alias = dim['alias']
            join_conditions = [f"{fact_alias}.{fk} = {dim_alias}.{pk}" for fk, pk in dim['join_key']]
            join_clause.append(f"LEFT JOIN iceberg.gold.{dim_table} AS {dim_alias} ON " + " AND ".join(join_conditions))
            select_clause.append(f"{dim_alias}.{dim_alias}_key")
        join_clause = "\n".join(join_clause)
        select_clause = ",\n".join(select_clause)
        
        query = f"""
        SELECT
        {select_clause}
        FROM src as {fact_alias}
        {join_clause}
        """.strip()
        return query
        
    for i in range(1,3):
        if spark.catalog.tableExists(f"iceberg.gold.{src[i]}"):
            last_load= spark.sql(f"SELECT MAX(current_date) FROM iceberg.gold.{src[i]}").collect()[0][0]
        else:
            last_load = '1999-08-29 04:00:00'
            
        silver_weather_fact = spark.sql(f"select * from iceberg.silver.{src[i]} where current_date > '{last_load}'")
        silver_weather_fact.createOrReplaceTempView("src")
        
        query = generate_fact_query_incremental(Dimensions,fact_columms[i])
        
        gold_weather_fact = spark.sql(query)
        
        gold_weather_fact.show()
        
        gold_weather_fact.createOrReplaceTempView("src1")

        if spark.catalog.tableExists(f"iceberg.gold.{src[i]}"):
            spark.sql(f"""
            MERGE INTO iceberg.gold.{src[i]} as target
            USING src1 on src1.DimDate_key = target.DimDate_key and src1.DimLocation_key = target.DimLocation_key
            WHEN MATCHED AND src1.current_date > target.current_date THEN
                UPDATE SET *
            When NOT MATCHED THEN
                INSERT *
                    """)
        else :
            gold_weather_fact.writeTo(f"iceberg.gold.{src[i]}").create()
            
    spark.stop()
        

if __name__=='__main__':
    gold_Fact()