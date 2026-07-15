"""
Utilidades compartidas del pipeline: funciones de helpers comunes
usadas por múltiples notebooks del engine.
"""
from pyspark.sql import SparkSession


# NOTE: Databricks automatically injects the 'spark' session globally into notebooks.
# To keep unit testing and static analysis working, we export get_spark() here,
# which falls back to SparkSession.builder.getOrCreate() outside Databricks.
def get_spark() -> SparkSession:
    """Obtiene la sesión Spark activa."""
    return SparkSession.builder.getOrCreate()


def table_exists(table_name: str) -> bool:
    """Comprueba si una tabla existe en el catálogo."""
    spark = get_spark()
    try:
        return spark.catalog.tableExists(table_name)
    except Exception:
        try:
            spark.table(table_name).limit(1).collect()
            return True
        except Exception:
            return False


def quote_identifier_path(table_name: str) -> str:
    """Quotea cada parte de un identificador catalog.schema.table con backticks."""
    parts = [p.strip().strip("`") for p in table_name.split(".") if p and p.strip()]
    return ".".join([f"`{p.replace('`', '``')}`" for p in parts])


def create_delta_tables_from_schema(spark: SparkSession, catalog: str, schema: str, tables_schema: dict, logger=None):
    """
    Crea múltiples tablas Delta a partir de un diccionario de definición de esquema.
    
    Args:
        spark: La sesión de Spark activa.
        catalog: El nombre del catálogo.
        schema: El nombre del esquema.
        tables_schema: Diccionario con la definición de las tablas y sus columnas.
                       Formato: {"table_name": [("col_name", "col_type", "optional_comment"), ...]}
        logger: Instancia de logger opcional para registrar el progreso.
    """
    from delta.tables import DeltaTable

    for table_name, columns in tables_schema.items():
        if logger:
            logger.info(f"Asegurando tabla {catalog}.{schema}.{table_name}...")
            
        builder = DeltaTable.createIfNotExists(spark).tableName(f"{catalog}.{schema}.{table_name}")
        for col_info in columns:
            col_name = col_info[0]
            col_type = col_info[1]
            col_comment = col_info[2] if len(col_info) > 2 else None
            
            if col_comment:
                builder = builder.addColumn(col_name, col_type, comment=col_comment)
            else:
                builder = builder.addColumn(col_name, col_type)
                
        builder.execute()
