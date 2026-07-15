import json
from typing import Dict, List, Any
from pyspark.sql import functions as F
from pyspark.sql import DataFrame
import pyspark.sql.types as T
from typing import Optional, Tuple
from pyspark.sql import Window, SparkSession
from delta.tables import DeltaTable
from lib.common import table_exists
from lib.bronze_transforms import to_snake_case

def parse_json_map(value: str) -> Dict[str, str]:
    if value is None or str(value).strip() == "":
        return {}
    if isinstance(value, dict):
        return value
    return json.loads(value)


def parse_csv_cols(value: str) -> List[str]:
    if value is None:
        return []
    return [x.strip() for x in str(value).split(',') if x.strip()]


def _get_struct_field(struct_type: T.DataType, field_name: str):
    if not isinstance(struct_type, T.StructType):
        return None
    for f in struct_type.fields:
        if f.name == field_name:
            return f
    return None


def flatten_bronze_data_array(df: DataFrame, array_col: str = "data") -> DataFrame:
    """
    Flatten a specific JSON array column (usually 'data' from Factiva API responses).
    """
    if array_col not in df.columns:
        return df
    field = _get_struct_field(df.schema, array_col)
    if not field or not isinstance(field.dataType, T.ArrayType) or not isinstance(field.dataType.elementType, T.StructType):
        return df
    
    tech_cols = [c for c in df.columns if c != array_col]
    exploded = df.select(*[F.col(c) for c in tech_cols], F.explode_outer(F.col(array_col)).alias("__data"))
    data_fields = [f.name for f in field.dataType.elementType.fields]
    select_exprs = [F.col(c) for c in tech_cols]
    
    for c in data_fields:
        if c not in tech_cols:
            select_exprs.append(F.col(f"__data.`{c}`").alias(c))
        else:
            select_exprs.append(F.col(f"__data.`{c}`").alias(f"{c}_from_data"))
            
    return exploded.select(*select_exprs)


def flatten_structs_recursive(
    df: DataFrame,
    struct_cols: List[str] = None,
    prefix_sep: str = "_",
    drop_struct: bool = False,
    skip_existing: bool = False
) -> DataFrame:
    """
    Flatten structs dynamically.
    """
    def _flatten(df, parent_col, parent_prefix):
        field = next((f for f in df.schema.fields if f.name == parent_col), None)
        if not field:
            return df

        if isinstance(field.dataType, T.StructType):
            for nested in field.dataType.fields:
                nested_name = nested.name
                new_col = f"{parent_prefix}{prefix_sep}{nested_name}"

                if skip_existing and new_col in df.columns:
                    continue

                df = df.withColumn(new_col, F.col(f"{parent_col}.{nested_name}"))

                if isinstance(nested.dataType, T.StructType):
                    df = _flatten(df, new_col, new_col)
                elif isinstance(nested.dataType, T.ArrayType) and isinstance(nested.dataType.elementType, T.StructType):
                    df = _flatten_array(df, f"{parent_col}.{nested_name}", new_col)

            if drop_struct:
                df = df.drop(parent_col)

        return df

    def _flatten_array(df, col_expr, prefix):
        tmp_col = f"__tmp_{prefix}"
        df = df.withColumn(tmp_col, F.explode_outer(F.col(col_expr)))
        field = next((f for f in df.schema.fields if f.name == tmp_col), None)

        if isinstance(field.dataType, T.StructType):
            for nested in field.dataType.fields:
                new_col = f"{prefix}{prefix_sep}{nested.name}"
                df = df.withColumn(new_col, F.col(f"{tmp_col}.{nested.name}"))

        df = df.drop(tmp_col)
        return df

    if struct_cols is None:
        struct_cols = [
            f.name for f in df.schema.fields
            if isinstance(f.dataType, T.StructType)
        ]

    for col in struct_cols:
        df = _flatten(df, col, col)

    return df


def normalize_columns(df: DataFrame) -> DataFrame:
    cols = df.columns
    exprs = [F.col(c) if c.startswith("_") else F.col(c).alias(to_snake_case(c)) for c in cols]
    return df.select(*exprs)


def apply_rename_map(df: DataFrame, rename_map: Dict[str, str]) -> DataFrame:
    import logging
    logger = logging.getLogger("silver_transforms")
    df_cols = set(df.columns)
    for src, tgt in rename_map.items():
        src_norm = to_snake_case(src)
        tgt_norm = to_snake_case(tgt)
        if src_norm not in df_cols:
            logger.warning(f"La columna mapeada '{src}' (normalizada a '{src_norm}') no se encuentra en el DataFrame de origen. Se ignorara su renombrado.")
            continue
        if src_norm != tgt_norm:
            df = df.withColumnRenamed(src_norm, tgt_norm)
    return df


def clean_string_col(col_name: str):
    c = F.trim(F.col(col_name).cast("string"))
    return F.when(c == "", F.lit(None)).otherwise(c)


def apply_padding_if_needed(col_expr, cast_spec: Dict):
    pad_left = cast_spec.get("pad_left")
    if pad_left is not None and str(pad_left).strip() != "":
        return F.lpad(col_expr, int(pad_left), "0")
    return col_expr


def apply_cast_map(df: DataFrame, cast_map: Dict) -> DataFrame:
    for col_name, cast_spec in cast_map.items():
        col_norm = to_snake_case(col_name)
        if col_norm not in df.columns:
            continue
        if isinstance(cast_spec, str):
            data_type = cast_spec.lower().strip()
            if data_type == "date":
                df = df.withColumn(col_norm, F.to_date(clean_string_col(col_norm)))
            elif data_type == "timestamp":
                df = df.withColumn(col_norm, F.to_timestamp(clean_string_col(col_norm)))
            # [START] timestamp_ms added for Factiva migration. 
            # Si se descarta la migración, este bloque puede ser eliminado.
            elif data_type == "timestamp_ms":
                df = df.withColumn(col_norm, (F.col(col_norm).cast("long") / 1000).cast("timestamp"))
            # [END] timestamp_ms
            else:
                df = df.withColumn(col_norm, F.col(col_norm).cast(data_type))
        elif isinstance(cast_spec, dict):
            data_type = cast_spec.get("type", "").lower().strip()
            date_format = cast_spec.get("format")
            if not data_type:
                raise ValueError(f"No se ha informado 'type' para la columna {col_name}: {cast_spec}")
            if data_type == "date":
                date_col = clean_string_col(col_norm)
                date_col = apply_padding_if_needed(date_col, cast_spec)
                if date_format:
                    df = df.withColumn(col_norm, F.to_date(date_col, date_format))
                else:
                    df = df.withColumn(col_norm, F.to_date(date_col))
            elif data_type == "timestamp":
                ts_col = clean_string_col(col_norm)
                ts_col = apply_padding_if_needed(ts_col, cast_spec)
                if date_format:
                    df = df.withColumn(col_norm, F.to_timestamp(ts_col, date_format))
                else:
                    df = df.withColumn(col_norm, F.to_timestamp(ts_col))
            # [START] timestamp_ms added for Factiva migration. 
            # Si se descarta la migración, este bloque puede ser eliminado.
            elif data_type == "timestamp_ms":
                df = df.withColumn(col_norm, (F.col(col_norm).cast("long") / 1000).cast("timestamp"))
            # [END] timestamp_ms
            else:
                df = df.withColumn(col_norm, F.col(col_norm).cast(data_type))
        else:
            raise ValueError(f"Formato de cast no soportado para columna {col_name}: {cast_spec}")
    return df


def apply_not_null_rules(df: DataFrame, dq_rules: Dict) -> tuple:
    not_null_cols = dq_rules.get('not_null', []) if dq_rules else []
    
    if not not_null_cols:
        return df, None
        
    import functools
    import operator
    
    conds = [F.col(to_snake_case(c)).isNull() for c in not_null_cols]
    is_invalid_expr = functools.reduce(operator.or_, conds)
    
    # Construir un array con los nombres de las columnas que son nulas
    null_reasons = F.array_except(
        F.array(*[F.when(F.col(to_snake_case(c)).isNull(), F.lit(c)) for c in not_null_cols]),
        F.array(F.lit(None))
    )
    error_str = F.concat(F.lit("Null values in required columns: "), F.array_join(null_reasons, ", "))
    
    rejected_df = df.filter(is_invalid_expr).withColumn("_error_reason", error_str)
    valid_df = df.filter(~is_invalid_expr)
    
    return valid_df, rejected_df

def is_empty(df: DataFrame) -> bool:
    return df.isEmpty()

def count_rows(df: DataFrame) -> int:
    return df.count()

def normalize_table_type(value: Optional[str]) -> str:
    return (value or "").strip().lower()

def _priority_order_exprs(df: DataFrame) -> list:
    """
    Devuelve la lista de expresiones de orden por prioridad estándar.
    Solo incluye columnas que existan en el DataFrame.
    Prioridad: _source_period DESC > _process_date DESC > _file_modification_time DESC > _ingest_ts DESC
    """
    orders = []
    if "_source_period" in df.columns:
        orders.append(F.col("_source_period").desc_nulls_last())
    if "_process_date" in df.columns:
        orders.append(F.col("_process_date").desc_nulls_last())
    if "_file_modification_time" in df.columns:
        orders.append(F.col("_file_modification_time").desc_nulls_last())
    if "_ingest_ts" in df.columns:
        orders.append(F.col("_ingest_ts").desc_nulls_last())
    if not orders:
        orders.append(F.monotonically_increasing_id().desc())
    return orders


def _priority_order_sql(df: DataFrame) -> str:
    """
    Devuelve la cláusula ORDER BY como string SQL con el mismo orden de prioridad.
    """
    parts = []
    if "_source_period" in df.columns:
        parts.append("`_source_period` DESC NULLS LAST")
    if "_process_date" in df.columns:
        parts.append("`_process_date` DESC NULLS LAST")
    if "_file_modification_time" in df.columns:
        parts.append("`_file_modification_time` DESC NULLS LAST")
    if "_ingest_ts" in df.columns:
        parts.append("`_ingest_ts` DESC NULLS LAST")
    return ", ".join(parts) if parts else "1 DESC"


def deduplicate(df: DataFrame, pk_cols_str: Optional[str], dedupe_order_expr: Optional[str]) -> DataFrame:
    """
    Deduplicación por PK. Si no hay orden explícito, aplica el orden de prioridad estándar:
    _source_period > _process_date > _file_modification_time > _ingest_ts.
    """
    pk_cols = [c.strip() for c in parse_csv_cols(pk_cols_str) if c.strip()]
    if not pk_cols:
        return df.dropDuplicates()
    missing = [c for c in pk_cols if c not in df.columns]
    if missing:
        raise ValueError(f"Columnas PK no encontradas para deduplicar: {missing}")

    if dedupe_order_expr:
        orders = []
        for raw in dedupe_order_expr.split(","):
            item = raw.strip()
            if not item:
                continue
            parts = item.split()
            col_name = parts[0].strip("`")
            direction = parts[1].lower() if len(parts) > 1 else "asc"
            if col_name not in df.columns:
                continue
            orders.append(F.col(col_name).desc_nulls_last() if direction == "desc" else F.col(col_name).asc_nulls_last())
    else:
        orders = _priority_order_exprs(df)

    w = Window.partitionBy(*[F.col(c) for c in pk_cols]).orderBy(*orders)
    return df.withColumn("__rn", F.row_number().over(w)).filter(F.col("__rn") == 1).drop("__rn")

def _deduplicate_fact_history(df: DataFrame, pk_cols_str: Optional[str]) -> DataFrame:
    """
    Para tablas fact (histórico), elimina únicamente las ejecuciones duplicadas
    accidentales de ADF: registros con la misma (pk, _source_period, _process_date)
    generados en el mismo día de ejecución. Se conserva solo la última escritura.
    Preserva la historia completa entre distintos periodos.
    """
    pk_cols = [c.strip() for c in parse_csv_cols(pk_cols_str) if c.strip()]
    
    # Construir la partition key: pk + _source_period (si existe) + _process_date (si existe)
    dedup_partition_cols = list(pk_cols)
    if "_source_period" in df.columns:
        dedup_partition_cols.append("_source_period")
    if "_process_date" in df.columns:
        dedup_partition_cols.append("_process_date")

    if not dedup_partition_cols:
        return df

    # Desempate: file_modification_time > ingest_ts
    tie_break = []
    if "_file_modification_time" in df.columns:
        tie_break.append(F.col("_file_modification_time").desc_nulls_last())
    if "_ingest_ts" in df.columns:
        tie_break.append(F.col("_ingest_ts").desc_nulls_last())
    if not tie_break:
        return df  # Sin criterio de desempate, no podemos decidir, devolvemos tal cual

    w = Window.partitionBy(*[F.col(c) for c in dedup_partition_cols]).orderBy(*tie_break)
    return df.withColumn("__rn", F.row_number().over(w)).filter(F.col("__rn") == 1).drop("__rn")


def write_fact_scd2(spark: SparkSession, df: DataFrame, target_table: str, pk_cols_str: Optional[str], dedupe_order_expr: Optional[str], domain: str, object_name: str) -> int:
    """
    SCD2 para tablas FACT con historia completa por periodo.

    Antes del merge se aplica _deduplicate_fact_history para eliminar ejecuciones
    duplicadas accidentales de ADF (mismo pk + _source_period + _process_date).
    La historia entre distintos periodos se conserva siempre.

    La merge key incluye pk + _source_period (si existe) para que cada fila
    de negocio (pk + periodo) tenga su propia línea de historia SCD2.
    """
    pk_cols = [c.strip() for c in parse_csv_cols(pk_cols_str) if c.strip()]
    if not pk_cols:
        raise ValueError(f"No hay pk_cols configuradas para hacer SCD2 en {target_table}")

    # 1. Eliminar re-ejecuciones accidentales de ADF preservando la historia de periodos
    df = _deduplicate_fact_history(df, pk_cols_str)

    rows = count_rows(df)
    if rows == 0:
        return 0

    # 2. La clave de merge en fact incluye el _source_period (cuando existe)
    #    para que cada (pk, periodo) genere su propia línea histórica
    merge_pk_cols = list(pk_cols)
    if "_source_period" in df.columns:
        merge_pk_cols.append("_source_period")

    df = df.withColumn("_domain", F.lit(domain)) \
           .withColumn("_object_name", F.lit(object_name)) \
           .withColumn("is_current", F.lit(True)) \
           .withColumn("valid_from", F.current_timestamp()) \
           .withColumn("valid_to", F.lit(None).cast("timestamp")) \
           .withColumn("silver_created_at", F.current_timestamp()) \
           .withColumn("silver_updated_at", F.current_timestamp())

    if not table_exists(target_table):
        df.write.format("delta").mode("append").saveAsTable(target_table)
    else:
        business_cols = [
            c for c in df.columns
            if not c.startswith("_")
            and c not in ("is_current", "valid_from", "valid_to", "silver_created_at", "silver_updated_at")
        ]
        target_current_df = spark.read.table(target_table).filter(F.col("is_current") == True)

        for c in business_cols:
            if c not in target_current_df.columns:
                target_current_df = target_current_df.withColumn(c, F.lit(None).cast(df.schema[c].dataType))

        target_select_cols = [F.col(c) for c in merge_pk_cols]
        target_select_cols.append(F.xxhash64(*[F.col(c) for c in business_cols]).alias("__tgt_hash"))
        target_df = target_current_df.select(*target_select_cols)

        df = df.withColumn("__src_hash", F.xxhash64(*[F.col(c) for c in business_cols]))
        df = df.join(target_df, on=merge_pk_cols, how="left")
        df = df.filter(F.col("__tgt_hash").isNull() | (F.col("__src_hash") != F.col("__tgt_hash")))
        df = df.drop("__tgt_hash", "__src_hash")

        if df.isEmpty():
            return rows

        update_df = df.withColumn("__is_update", F.lit(True))
        insert_df  = df.withColumn("__is_update", F.lit(False))
        staged_df  = update_df.unionByName(insert_df)

        merge_cond = " AND ".join([f"t.`{c}` <=> s.`{c}`" for c in merge_pk_cols])
        insert_values = {c: f"s.`{c}`" for c in df.columns}

        DeltaTable.forName(spark, target_table).alias("t").merge(
            staged_df.alias("s"),
            f"{merge_cond} AND s.__is_update = true AND t.is_current = true"
        ).whenMatchedUpdate(
            set={
                "is_current": F.lit(False),
                "valid_to": "s.valid_from",
                "silver_updated_at": F.current_timestamp()
            }
        ).whenNotMatchedInsert(
            condition="s.__is_update = false",
            values=insert_values
        ).execute()

    # Vista dedup: registro activo más reciente por pk (sin periodo en partición)
    pk_sql = ", ".join([f"`{c}`" for c in pk_cols])
    view_name = f"{target_table}_dedup"
    spark.sql(f"""
        CREATE OR REPLACE VIEW {view_name} AS
        SELECT * FROM {target_table} WHERE is_current = true
    """)

    return rows


def filter_latest_snapshot(df: DataFrame) -> DataFrame:
    """
    Filtra globalmente el DataFrame para quedarse únicamente con el snapshot
    más reciente, aplicando la cascada de prioridades:
    _source_period (si existe) > _process_date > _file_modification_time > _ingest_ts.
    Cada filtro es defensivo: si la columna no existe o el valor es null, se omite.
    Uso: table_type = snapshot.
    """
    if is_empty(df):
        return df

    for col_name in ("_source_period", "_process_date", "_file_modification_time", "_ingest_ts"):
        if col_name not in df.columns:
            continue
        max_val = df.agg(F.max(col_name).alias("m")).collect()[0]["m"]
        if max_val is not None:
            df = df.filter(F.col(col_name) == F.lit(max_val))

    return df

def write_overwrite(spark: SparkSession, df: DataFrame, target_table: str) -> int:
    rows = count_rows(df)
    if rows == 0:
        return 0
        
    df = df.withColumn("silver_created_at", F.current_timestamp())
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target_table)
    
    return rows

def write_silver_incremental(spark: SparkSession, df: DataFrame, cfg: Dict[str, Any], domain: str, object_name: str) -> Tuple[List[Tuple[str, int]], int]:
    """
    Enrutador principal de escritura Silver.

    table_type = snapshot:
        Filtra globalmente al snapshot más reciente y sobreescribe la tabla completa.
    table_type = fact:
        SCD2 con historia completa por (pk + _source_period). Elimina re-ejecuciones
        accidentales de ADF (mismo pk + periodo + process_date) antes del merge.
    """
    target_table = cfg["target_table"]
    table_type = normalize_table_type(cfg.get("table_type"))
    pk_cols = cfg.get("pk_cols")
    dedupe_order_expr = cfg.get("dedupe_order_expr")

    writes: List[Tuple[str, int]] = []

    if is_empty(df):
        return writes, 0

    if table_type == "snapshot":
        df = filter_latest_snapshot(df)
        rows_written = write_overwrite(spark, df, target_table)
    elif table_type == "fact":
        rows_written = write_fact_scd2(spark, df, target_table, pk_cols, dedupe_order_expr, domain, object_name)
    else:
        raise ValueError(f"table_type '{table_type}' no reconocido. Valores válidos: snapshot, fact.")

    writes.append((target_table, rows_written))
    return writes, rows_written

def read_bronze_incremental(source_table: str, previous_wm: Optional[str]) -> DataFrame:
    spark = SparkSession.getActiveSession()
    df = spark.read.table(source_table)
    if previous_wm:
        df = df.filter(F.col("_ingest_ts") > F.lit(previous_wm).cast("timestamp"))
    return df

def apply_silver_transformations(df: DataFrame, cfg: Dict[str, Any]) -> DataFrame:
    if cfg.get("struct_column"):
        df = flatten_bronze_data_array(df, cfg["struct_column"])
    df = flatten_structs_recursive(df, drop_struct=True)
    
    df = normalize_columns(df)
    
    if cfg.get("rename_map_json"):
        rename_map = parse_json_map(cfg["rename_map_json"])
        if rename_map:
            df = apply_rename_map(df, rename_map)
            
    if cfg.get("cast_map_json"):
        cast_map = parse_json_map(cfg["cast_map_json"])
        if cast_map:
            df = apply_cast_map(df, cast_map)
            
    if cfg.get("dq_rules_json"):
        dq_rules = parse_json_map(cfg["dq_rules_json"])
        if dq_rules:
            df, rejected_df = apply_not_null_rules(df, dq_rules)
            # Todo: Persist rejected_df
            
    return df

