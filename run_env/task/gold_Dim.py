from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql import functions as F
from pyspark.sql import Window
from datetime import datetime, timedelta


def gold_Dim():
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

    spark.sql("create database if not exists iceberg.gold")

#####################Dim_date######################    

    silver_Date = spark.read.format("iceberg").load("iceberg.silver.Dim_Date")

    if (spark.catalog.tableExists("iceberg.gold.Dim_Date")):
        last_key = spark.sql("SELECT MAX(current_date)  FROM iceberg.gold.Dim_Date").collect()[0][0]
    else :
        last_key = '1999-08-29 04:00:00'
    
    gold_Date = silver_Date.filter(silver_Date.current_date > last_key)

    gold_Date = gold_Date.withColumn("DimDate_key", F.date_format("date", "yyyyMMddHH").cast("int")) 

    if spark.catalog.tableExists("iceberg.gold.Dim_Date"):
        gold_Date.writeTo("iceberg.gold.Dim_Date").append()
    else:
        gold_Date.writeTo("iceberg.gold.Dim_Date").create()
        
#####################Dim_location######################            
        
    silver_Location = spark.read.format("iceberg").load("iceberg.silver.Dim_Location")

    if (spark.catalog.tableExists("iceberg.gold.Dim_Location")):
        last_key_loc = spark.sql("SELECT min(current_date)  FROM iceberg.gold.Dim_Location").collect()[0][0]
    else :
        last_key_loc = '1999-08-29 04:00:00'
        
    gold_Location_src = silver_Location.filter(silver_Location.current_date > last_key_loc)

    if (spark.catalog.tableExists("iceberg.gold.Dim_Location")):
        gold_Location_trg = spark.read.format("iceberg").load("iceberg.gold.Dim_Location")
    else :
        gold_Location_trg = spark.sql("select latitude, longitude ,cast('0' as int) as DimLocation_key, current_timestamp() as create_date, current_timestamp() as update_date from iceberg.silver.Dim_Location where 1=0" )

    gold_Location_src.createOrReplaceTempView("src")
    gold_Location_trg.createOrReplaceTempView("trg")

    df_join = spark.sql("""
                select src.*
                ,trg.DimLocation_key
                ,trg.create_date
                ,trg.update_date
                from src 
                left join trg 
                on src.latitude = trg.latitude and src.longitude = trg.longitude
                        """)

    df_new = df_join.filter(df_join.DimLocation_key.isNull()) 
    df_old = df_join.filter(df_join.DimLocation_key.isNotNull())

    if (spark.catalog.tableExists("iceberg.gold.Dim_Location")):
        max_surrogate_key = spark.sql("SELECT MAX(DimLocation_key)  FROM iceberg.gold.Dim_Location").collect()[0][0]
    else :
        max_surrogate_key = 0
        
    window = Window.orderBy("latitude", "longitude")
    df_new = df_new.withColumn("DimLocation_key", F.row_number().over(window)+ F.lit(max_surrogate_key))
    df_new = df_new.withColumn("DimLocation_key", F.col("DimLocation_key").cast("bigint"))

    now = spark.sql("SELECT current_timestamp() AS now").collect()[0]["now"]

    df_new = df_new.withColumn("update_date", F.lit(now))\
                    .withColumn("create_date", F.lit(now))
                    
    df_old = df_old.withColumn("update_date", F.lit(now))

    df_union = df_new.unionByName(df_old)

    df_union.createOrReplaceTempView("src")


    if (spark.catalog.tableExists("iceberg.gold.Dim_Location")):
        spark.sql("""
                MERGE INTO iceberg.gold.Dim_Location AS tgt
                USING src 
                ON src.latitude = tgt.latitude and src.longitude = tgt.longitude
                WHEN MATCHED AND src.current_date > tgt.current_date THEN
                UPDATE SET *
                WHEN NOT MATCHED THEN
                INSERT *
            """)
    else :
        df_union.writeTo("iceberg.gold.Dim_Location").create()
        
    spark.stop()
    
if __name__=='__main__':
    gold_Dim()