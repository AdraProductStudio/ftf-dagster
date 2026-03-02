# src/my_etl_project/resources.py
import boto3
from dagster import resource, Field, StringSource
from pyspark.sql import SparkSession
from my_etl_project.constants import AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY


@resource(
    config_schema={
        "master": Field(StringSource, default_value="local[*]", description="Spark master URL")
    }
)
def pyspark_resource(context):
    """PySpark session resource."""
    spark = (
        SparkSession.builder
        .appName("Dagster Exchange Drugs ETL")
        .master(context.resource_config["master"])
        .getOrCreate()
    )
    context.log.info(f"Spark session started with master: {context.resource_config['master']}")
    return spark


@resource
def s3_client_resource(context):
    """Boto3 S3 client resource."""
    return boto3.client("s3")