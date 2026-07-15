import json
import logging
import sys
from typing import Optional
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable

class JSONFormatter(logging.Formatter):
    def format(self, record):
        log_record = {
            "timestamp": self.formatTime(record, self.datefmt),
            "level": record.levelname,
            "message": record.getMessage(),
            "logger": record.name
        }
        for key, value in record.__dict__.items():
            if key not in ["args", "asctime", "created", "exc_info", "exc_text", "filename", "funcName", "levelname", "levelno", "lineno", "module", "msecs", "message", "msg", "name", "pathname", "process", "processName", "relativeCreated", "stack_info", "thread", "threadName", "taskName"]:
                log_record[key] = value
                
        if record.exc_info:
            log_record["exception"] = self.formatException(record.exc_info)
            
        return json.dumps(log_record)

def get_logger(name="pipeline", as_json=True):
    logger = logging.getLogger(name)
    if not logger.handlers:
        logger.setLevel(logging.INFO)
        handler = logging.StreamHandler(sys.stdout)
        
        if as_json:
            formatter = JSONFormatter()
        else:
            formatter = logging.Formatter(
                '%(asctime)s | %(levelname)s | %(message)s'
            )
            
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        
        # Opcional: Para Databricks, evita que Py4J sea muy ruidoso
        logging.getLogger("py4j").setLevel(logging.ERROR)
        
    return logger

def get_spark():
    from lib.common import get_spark as _get_spark
    return _get_spark()

def log_run(run_log_table: str, run_id: str, pipeline_name: str, layer: str, watermark_type: str, source_system: str, object_name: str, source_table: str, target_table: str, target_physical_table: str, status: str, previous_wm=None, new_wm=None, rows_read: int = 0, rows_written: int = 0, rows_rejected: int = 0, files_read: int = 0, files_failed: int = 0, error_message: Optional[str] = None) -> None:
    spark = get_spark()
    df = spark.createDataFrame(
        [(run_id, pipeline_name, layer, source_system, object_name, source_table, target_table, target_physical_table, status, watermark_type, str(previous_wm) if previous_wm is not None else None, previous_wm, str(new_wm) if new_wm is not None else None, new_wm, int(rows_read), int(rows_written), int(rows_rejected), int(files_read), int(files_failed), error_message)],
        "run_id string, pipeline_name string, layer string, source_system string, object_name string, source_object string, target_object string, target_physical_object string, status string, watermark_type string, previous_watermark_value string, previous_watermark_ts timestamp, new_watermark_value string, new_watermark_ts timestamp, rows_read long, rows_written long, rows_rejected long, files_read long, files_failed long, error_message string",
    ).withColumn("now_ts", F.current_timestamp())

    DeltaTable.forName(spark, run_log_table).alias("t").merge(
        df.alias("s"),
        """
        t.run_id = s.run_id AND
        t.pipeline_name = s.pipeline_name AND
        t.layer = s.layer AND
        t.source_object = s.source_object AND
        t.target_object = s.target_object AND
        t.target_physical_object = s.target_physical_object
        """,
    ).whenMatchedUpdate(set={
        "status": "s.status",
        "end_ts": "CASE WHEN s.status IN ('SUCCESS','SUCCESS_NO_DATA','FAILED','SKIPPED') THEN s.now_ts ELSE t.end_ts END",
        "watermark_type": "s.watermark_type",
        "previous_watermark_value": "s.previous_watermark_value",
        "previous_watermark_ts": "s.previous_watermark_ts",
        "new_watermark_value": "s.new_watermark_value",
        "new_watermark_ts": "s.new_watermark_ts",
        "rows_read": "s.rows_read",
        "rows_written": "s.rows_written",
        "rows_rejected": "s.rows_rejected",
        "files_read": "s.files_read",
        "files_failed": "s.files_failed",
        "error_message": "s.error_message",
        "updated_at": "s.now_ts",
    }).whenNotMatchedInsert(values={
        "run_id": "s.run_id",
        "pipeline_name": "s.pipeline_name",
        "layer": "s.layer",
        "source_system": "s.source_system",
        "object_name": "s.object_name",
        "source_object": "s.source_object",
        "target_object": "s.target_object",
        "target_physical_object": "s.target_physical_object",
        "status": "s.status",
        "start_ts": "s.now_ts",
        "end_ts": "CASE WHEN s.status IN ('SUCCESS','SUCCESS_NO_DATA','FAILED','SKIPPED') THEN s.now_ts ELSE NULL END",
        "watermark_type": "s.watermark_type",
        "previous_watermark_value": "s.previous_watermark_value",
        "previous_watermark_ts": "s.previous_watermark_ts",
        "new_watermark_value": "s.new_watermark_value",
        "new_watermark_ts": "s.new_watermark_ts",
        "rows_read": "s.rows_read",
        "rows_written": "s.rows_written",
        "rows_rejected": "s.rows_rejected",
        "files_read": "s.files_read",
        "files_failed": "s.files_failed",
        "error_message": "s.error_message",
        "created_at": "s.now_ts",
        "updated_at": "s.now_ts",
    }).execute()
