# src/my_etl_project/assets/processing.py
from dagster import (
    asset,
    AssetExecutionContext,
    MetadataValue,
    Output,
)
from my_etl_project.resources import pyspark_resource, s3_client_resource
from my_etl_project.constants import S3_BUCKET, S3_PREFIX_BASE
from pyspark.sql import functions as F


@asset(
    required_resource_keys={"pyspark", "s3_client"},
    group_name="processing",
)
def processed_plans(
    context: AssetExecutionContext,
    downloaded_raw_files,  # depends on ingestion output
):
    """Load raw plans JSON files → process → write partitioned Parquet."""
    spark = context.resources.pyspark
    s3 = context.resources.s3_client

    # Example: list all plans JSONs (you can make this dynamic)
    prefix = f"{S3_PREFIX_BASE}/Plans/"
    response = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=prefix)
    json_keys = [obj["Key"] for obj in response.get("Contents", []) if obj["Key"].endswith(".json")]

    if not json_keys:
        context.log.warning("No plan JSON files found to process")
        return Output(None, metadata={"status": "no_data"})

    paths = [f"s3a://{S3_BUCKET}/{k}" for k in json_keys]
    df = spark.read.json(paths)

    # Basic cleaning / extraction (adapt to your schema)
    df = df.withColumn("state", F.lit("UNKNOWN"))  # replace with real extraction
    df = df.withColumn("issuer_id", F.lit("UNKNOWN"))

    # Compute metrics
    row_count = df.count()
    distinct_plans = df.select(F.countDistinct("plan_id").alias("n")).collect()[0]["n"]
    missing_name_pct = (
        df.filter(F.col("marketing_name").isNull()).count() / row_count * 100
        if row_count > 0 else 0
    )

    # Write partitioned
    output_path = f"s3a://{S3_BUCKET}/{S3_PREFIX_BASE}/processed/plans/"
    df.write.mode("overwrite").partitionBy("state").parquet(output_path)

    context.log.info(f"Wrote processed plans to {output_path}")

    return Output(
        value=output_path,
        metadata={
            "row_count": row_count,
            "distinct_plans": distinct_plans or 0,
            "missing_marketing_name_pct": round(missing_name_pct, 2),
            "output_path": output_path,
        }
    )


@asset(
    required_resource_keys={"pyspark", "s3_client"},
    group_name="processing",
)
def processed_formularies(
    context: AssetExecutionContext,
    downloaded_raw_files,
):
    # Similar logic for formularies — adapt column names
    # ...
    # (implement similarly to processed_plans)
    return Output(
        value="s3a://.../processed/formularies/",
        metadata={"example_metric": 123}
    )