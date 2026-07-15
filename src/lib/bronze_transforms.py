import re
from collections import defaultdict
from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from delta.tables import DeltaTable
import logging

logger = logging.getLogger("bronze_transforms")

def extract_process_date_from_path(col_name: str):
    """
    Intenta extraer la fecha de proceso desde el nombre de archivo o path.
    Soporta formato tradicional (YYYY-MM-DD) y particiones Hive (year=yyyy/month=MM/day=dd).
    """
    path_col = F.col(col_name)
    
    # 1. Intentar extraer particiones estilo Hive (year=yyyy/month=mm/day=dd)
    hive_pattern = r"year=(\d{4})/month=(\d{2})/day=(\d{2})"
    is_hive = F.regexp_extract(path_col, hive_pattern, 0) != ""
    
    hive_date_str = F.concat_ws("-", 
        F.regexp_extract(path_col, hive_pattern, 1),
        F.regexp_extract(path_col, hive_pattern, 2),
        F.regexp_extract(path_col, hive_pattern, 3)
    )
    
    # 2. Formato normal (YYYY-MM-DD, YYYY/MM/DD, YYYYMMDD)
    raw_date = F.regexp_extract(path_col, r"(?<!\d)(\d{4}[-/_]?\d{2}[-/_]?\d{2})(?!\d)", 1)
    normalized_date = F.regexp_replace(raw_date, r"[-/_]", "")
    normal_date = F.to_date(normalized_date, "yyyyMMdd")
    
    return F.when(is_hive, F.to_date(hive_date_str, "yyyy-MM-dd")).otherwise(normal_date)


def extract_period_from_path(col_name: str):
    """
    Extrae el periodo de negocio (yyyyMM como entero) desde el nombre del fichero.
    Busca el patrón 'periodo-yyyyMM' en la ruta. Devuelve null si no existe.
    Ejemplo: 'transacciones_periodo-202405_20240622.avro' -> 202405
    """
    raw = F.regexp_extract(F.col(col_name), r"periodo-(\d{6})", 1)
    return F.when(raw != "", raw.cast("int")).otherwise(F.lit(None).cast("int"))

def to_snake_case(name: str) -> str:
    """
    Normaliza nombres de columnas a snake_case.
    """
    if name is None:
        return "col"

    new_name = str(name).strip()
    new_name = re.sub(r"[\[\]'`\"]", "", new_name)
    new_name = new_name.replace(".", "_")
    new_name = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", new_name)
    new_name = re.sub(r"[^0-9a-zA-Z_]+", "_", new_name)
    new_name = re.sub(r"_+", "_", new_name)
    new_name = new_name.strip("_").lower()

    if not new_name:
        new_name = "col"

    if re.match(r"^\d", new_name):
        new_name = f"col_{new_name}"

    return new_name


def validate_reserved_technical_conflicts(columns: list, reserved_technical_cols: list, technical_prefix: str = "_"):
    """
    Valida si el fichero de entrada ya trae columnas técnicas reservadas.
    """
    conflicts = sorted(set(c for c in columns if c.startswith(technical_prefix) and c in reserved_technical_cols))
    if conflicts:
        raise ValueError(
            "El origen contiene columnas técnicas reservadas que colisionan con metadatos del pipeline: "
            + ", ".join(conflicts)
        )


def find_normalization_conflicts(columns: list, technical_prefix: str = "_") -> dict:
    """
    Devuelve conflictos donde múltiples columnas de negocio se normalizan al mismo nombre base.
    Las columnas técnicas (prefijo _) se excluyen automáticamente.
    """
    grouped = defaultdict(list)

    for c in columns:
        if c.startswith(technical_prefix):
            continue
        normalized = to_snake_case(c)
        grouped[normalized].append(c)

    conflicts = {normalized: originals for normalized, originals in grouped.items() if len(originals) > 1}
    return conflicts


def validate_conflicting_duplicates(columns: list, fail_on_duplicates: bool = True):
    """
    Valida duplicados conflictivos tras normalización.
    """
    conflicts = find_normalization_conflicts(columns)

    if conflicts:
        msg_lines = ["Se detectaron columnas conflictivas tras normalización:"]
        for normalized, originals in sorted(conflicts.items()):
            msg_lines.append(f"  - {normalized}: {', '.join(originals)}")
        message = "\n".join(msg_lines)

        if fail_on_duplicates:
            raise ValueError(message)
        else:
            logger.warning(message)


def validate_source_columns_before_pipeline_metadata(columns: list, reserved_technical_cols: list, fail_on_duplicates: bool = True):
    """
    Valida SOLO columnas originales del fichero antes de añadir metadatos del pipeline.
    """
    validate_reserved_technical_conflicts(columns, reserved_technical_cols)
    validate_conflicting_duplicates(columns, fail_on_duplicates)


def normalize_columns_unique(df: DataFrame, technical_prefix: str = "_") -> tuple:
    """
    Renombra columnas por posición usando toDF(*new_cols).
    Devuelve el DataFrame normalizado y el mapeo.
    """
    original_cols = df.columns
    seen = defaultdict(int)
    renamed_cols = []
    mapping = []

    for original in original_cols:
        if original.startswith(technical_prefix):
            new_name = original
        else:
            base = to_snake_case(original)
            if seen[base] > 0:
                new_name = f"{base}_{seen[base]}"
            else:
                new_name = base
            seen[base] += 1

        renamed_cols.append(new_name)
        mapping.append((original, new_name))

    if len(set(renamed_cols)) != len(renamed_cols):
        raise ValueError(
            "Tras renombrar, siguen existiendo duplicados en los nombres finales: "
            + ", ".join(renamed_cols)
        )

    return df.toDF(*renamed_cols), mapping


def print_column_mapping(mapping: list, title: str = "Mapeo de columnas", log_func=logger.debug):
    changes = [(orig, new) for orig, new in mapping if orig != new]
    if not changes:
        log_func(f"{title}: no hay cambios de nombres de columnas.")
        return

    log_func(title)
    for original, normalized in changes:
        log_func(f"{original}  -->  {normalized}")


def add_common_metadata(df: DataFrame, bronze_table_name: str, domain: str, object_name: str) -> DataFrame:
    """
    Añade columnas técnicas estándar del pipeline. La columna _source_period se extrae
    defensivamente del path en _source_file (si existe el patrón 'periodo-yyyyMM').
    Devuelve null si el fichero no incluye periodo en su nombre (ej. snapshots).
    """
    df = (
        df
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_bronze_table", F.lit(bronze_table_name))
        .withColumn("_source_system", F.lit(domain))
        .withColumn("_object_name", F.lit(object_name))
    )
    if "_source_file" in df.columns:
        df = df.withColumn("_source_period", extract_period_from_path("_source_file"))
    else:
        df = df.withColumn("_source_period", F.lit(None).cast("int"))
    return df


def upsert_ingestion_history(spark, catalog_ops: str, config_schema: str, target_table: str, files_df: DataFrame):
    target = DeltaTable.forName(spark, f"{catalog_ops}.{config_schema}.ingestion_history")

    src = files_df.select(
        F.lit(target_table).alias("target_table"),
        F.col("file_path").alias("file_path"),
        F.col("file_modification_time").alias("file_modification_time"),
        F.current_timestamp().alias("process_ts")
    )

    (
        target.alias("t")
        .merge(
            src.alias("s"),
            "t.target_table = s.target_table AND t.file_path = s.file_path"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
