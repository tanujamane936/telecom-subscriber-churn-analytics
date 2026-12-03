from pyspark import pipelines as dp
from pyspark.sql import functions as F

SOURCE_PATH = "/Volumes/telecom/telecom_schema/landing/"

def read_csv(file_name):
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("pathGlobFilter", file_name)
        .load(SOURCE_PATH)
    )

def add_bronze_metadata(df):
    return (
        df.withColumn("ingestion_timestamp", F.current_timestamp())
          .withColumn("source_file_name", F.col("_metadata.file_path"))
    )

@dp.table
def bronze_plans():
    return add_bronze_metadata(read_csv("plans.csv"))

@dp.table
def bronze_subscribers():
    return add_bronze_metadata(read_csv("subscribers.csv"))

@dp.table
def bronze_usage():
    return add_bronze_metadata(read_csv("usage.csv"))

@dp.table
def bronze_tickets():
    return add_bronze_metadata(read_csv("tickets.csv"))
