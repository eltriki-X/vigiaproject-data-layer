from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable

from lib.common import get_spark, quote_identifier_path



def get_watermark(pipeline_name: str, layer: str, watermark_type: str, watermark_table: str, source_system: str, object_name: str, source_table: str, target_table: str):
    spark = get_spark()
    rows = (
        spark.table(watermark_table)
        .filter(
            (F.col("pipeline_name") == F.lit(pipeline_name))
            & (F.col("layer") == F.lit(layer))
            & (F.col("source_system") == F.lit(source_system))
            & (F.col("object_name") == F.lit(object_name))
            & (F.col("source_object") == F.lit(source_table))
            & (F.col("target_object") == F.lit(target_table))
            & (F.col("watermark_type") == F.lit(watermark_type))
        )
        .select("watermark_ts")
        .limit(1)
        .collect()
    )
    return rows[0]["watermark_ts"] if rows else None

def update_watermark(pipeline_name: str, layer: str, watermark_type: str, watermark_table: str, source_system: str, object_name: str, source_table: str, target_table: str, run_id: str, new_wm, rows_read: int, rows_written: int) -> None:
    if new_wm is None:
        return
    spark = get_spark()
    src = spark.createDataFrame(
        [(pipeline_name, layer, source_system, object_name, source_table, target_table, watermark_type, str(new_wm), new_wm, run_id, int(rows_read), int(rows_written), "SUCCESS")],
        "pipeline_name string, layer string, source_system string, object_name string, source_object string, target_object string, watermark_type string, watermark_value string, watermark_ts timestamp, last_success_run_id string, rows_read long, rows_written long, status string",
    ).withColumn("last_success_run_ts", F.current_timestamp()).withColumn("created_at", F.current_timestamp()).withColumn("updated_at", F.current_timestamp())

    DeltaTable.forName(spark, watermark_table).alias("t").merge(
        src.alias("s"),
        """
        t.pipeline_name = s.pipeline_name AND
        t.layer = s.layer AND
        t.source_system = s.source_system AND
        t.object_name = s.object_name AND
        t.source_object = s.source_object AND
        t.target_object = s.target_object AND
        t.watermark_type = s.watermark_type
        """,
    ).whenMatchedUpdate(set={
        "watermark_value": "s.watermark_value",
        "watermark_ts": "s.watermark_ts",
        "last_success_run_id": "s.last_success_run_id",
        "last_success_run_ts": "s.last_success_run_ts",
        "rows_read": "s.rows_read",
        "rows_written": "s.rows_written",
        "status": "s.status",
        "updated_at": "s.updated_at",
    }).whenNotMatchedInsert(values={
        "pipeline_name": "s.pipeline_name",
        "layer": "s.layer",
        "source_system": "s.source_system",
        "object_name": "s.object_name",
        "source_object": "s.source_object",
        "target_object": "s.target_object",
        "watermark_type": "s.watermark_type",
        "watermark_value": "s.watermark_value",
        "watermark_ts": "s.watermark_ts",
        "last_success_run_id": "s.last_success_run_id",
        "last_success_run_ts": "s.last_success_run_ts",
        "rows_read": "s.rows_read",
        "rows_written": "s.rows_written",
        "status": "s.status",
        "created_at": "s.created_at",
        "updated_at": "s.updated_at",
    }).execute()
