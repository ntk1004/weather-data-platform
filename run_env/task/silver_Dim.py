from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql import functions as F

def silver_Dim():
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

    df=spark.read.table("iceberg.bronze.weather_data")

#####################Dim_date######################    

    dim_date=df.select('date','current_date')

    dim_date=dim_date.withColumn('year',F.year('date'))\
                    .withColumn('month',F.month('date'))\
                    .withColumn('day',F.day('date'))\
                    .withColumn('hour',F.hour('date'))
                        
    dim_date.createOrReplaceTempView("src")

    if spark.catalog.tableExists("iceberg.silver.Dim_Date"):

        spark.sql("""
        MERGE INTO iceberg.silver.Dim_Date AS trg
        USING src
        ON trg.date = src.date 
        WHEN NOT MATCHED THEN
        INSERT *
        """)
    else:
        spark.sql("CREATE database IF NOT EXISTS iceberg.silver")
        dim_date.writeTo("iceberg.silver.Dim_Date").create()
        
#####################Dim_location######################        
        
    dim_location = df.select('city','latitude','longitude','timezone','current_date')
    dim_location=dim_location.drop_duplicates(subset=['latitude','longitude'])

    dim_location.createOrReplaceTempView("src")

    if spark.catalog.tableExists("iceberg.silver.Dim_Location"):

        spark.sql("""
        MERGE INTO iceberg.silver.Dim_Location AS trg
        USING src
        ON trg.latitude = src.latitude AND trg.longitude = src.longitude
        WHEN  MATCHED AND src.current_date > trg.current_date THEN
            UPDATE SET *
        WHEN NOT MATCHED THEN
        INSERT *
        """)
    else:
        spark.sql("CREATE database IF NOT EXISTS iceberg.silver")
        dim_location.writeTo("iceberg.silver.Dim_Location").create()
        
    spark.stop()
    
if __name__=='__main__':
    silver_Dim()