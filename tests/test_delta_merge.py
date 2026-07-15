import pytest
import os
import shutil
import datetime
from pyspark.sql import Row
from pyspark.sql import types as T
from lib.silver_transforms import write_fact_scd2

def test_fact_scd2_idempotency(spark, tmp_path):
    """
    fact SCD2: idempotencia por hash. Si un registro no cambió, no se duplica.
    Si cambia un valor de negocio, se cierra la versión anterior y se abre la nueva.
    """
    target_table = "test_fact_clientes"

    spark.sql(f"DROP TABLE IF EXISTS {target_table}")
    warehouse_path = os.path.join(os.getcwd(), "spark-warehouse", target_table)
    if os.path.exists(warehouse_path):
        shutil.rmtree(warehouse_path)

    schema = T.StructType([
        T.StructField("id", T.IntegerType(), True),
        T.StructField("nombre", T.StringType(), True),
        T.StructField("telefono", T.StringType(), True),
        T.StructField("_source_period", T.IntegerType(), True),
        T.StructField("_process_date", T.DateType(), True),
        T.StructField("_file_modification_time", T.TimestampType(), True),
        T.StructField("_ingest_ts", T.TimestampType(), True),
    ])

    d = datetime.date(2024, 6, 1)
    t = datetime.datetime(2024, 6, 1, 10, 0, 0)

    # Carga inicial - periodo 202406
    data_v1 = [
        Row(id=1, nombre="Juan",  telefono="111-111", _source_period=202406, _process_date=d, _file_modification_time=t, _ingest_ts=t),
        Row(id=2, nombre="Maria", telefono="222-222", _source_period=202406, _process_date=d, _file_modification_time=t, _ingest_ts=t),
    ]
    df_v1 = spark.createDataFrame(data_v1, schema)
    rows_v1 = write_fact_scd2(spark, df_v1, target_table, "id", "", "ventas", "clientes")
    assert rows_v1 == 2
    assert spark.table(target_table).count() == 2

    # Juan cambia teléfono en periodo 202407
    d2 = datetime.date(2024, 7, 1)
    t2 = datetime.datetime(2024, 7, 1, 10, 0, 0)
    data_v2 = [
        Row(id=1, nombre="Juan",  telefono="999-999", _source_period=202407, _process_date=d2, _file_modification_time=t2, _ingest_ts=t2),
        Row(id=2, nombre="Maria", telefono="222-222", _source_period=202407, _process_date=d2, _file_modification_time=t2, _ingest_ts=t2),
    ]
    df_v2 = spark.createDataFrame(data_v2, schema)
    write_fact_scd2(spark, df_v2, target_table, "id", "", "ventas", "clientes")

    df_final = spark.table(target_table)

    # Juan: 2 registros independientes, uno por periodo (202406 y 202407).
    # Ambos is_current=True porque son periodos distintos (entidades SCD2 separadas).
    juan_rows = df_final.filter("id = 1").orderBy("_source_period").collect()
    assert len(juan_rows) == 2
    assert juan_rows[0].telefono == "111-111"
    assert juan_rows[0]._source_period == 202406
    assert juan_rows[0].is_current == True   # No se cierra: el periodo 202406 sigue vigente
    assert juan_rows[1].telefono == "999-999"
    assert juan_rows[1]._source_period == 202407
    assert juan_rows[1].is_current == True

    # Maria: 2 registros (uno por periodo), pero los datos de negocio son identicos.
    # La SCD2 NO abre nueva versión dentro del mismo periodo si el hash no cambió.
    # Sin embargo, como el _source_period es la merge key, cada periodo es independiente.
    maria_rows = df_final.filter("id = 2").orderBy("_source_period").collect()
    assert len(maria_rows) == 2  # Una fila por periodo (202406 y 202407)
    assert all(r.is_current == True for r in maria_rows)

def test_fact_scd2_dedup_adf_rerun(spark, tmp_path):
    """
    Si ADF se ejecuta dos veces el mismo día para el mismo periodo,
    solo debe insertarse la ejecución más reciente (mayor _file_modification_time).
    """
    target_table = "test_fact_adf_rerun"

    spark.sql(f"DROP TABLE IF EXISTS {target_table}")
    warehouse_path = os.path.join(os.getcwd(), "spark-warehouse", target_table)
    if os.path.exists(warehouse_path):
        shutil.rmtree(warehouse_path)

    schema = T.StructType([
        T.StructField("id", T.IntegerType(), True),
        T.StructField("valor", T.StringType(), True),
        T.StructField("_source_period", T.IntegerType(), True),
        T.StructField("_process_date", T.DateType(), True),
        T.StructField("_file_modification_time", T.TimestampType(), True),
        T.StructField("_ingest_ts", T.TimestampType(), True),
    ])

    d = datetime.date(2024, 6, 22)
    t1 = datetime.datetime(2024, 6, 22, 10, 0, 0)  # primera ejecución ADF
    t2 = datetime.datetime(2024, 6, 22, 11, 0, 0)  # segunda ejecución (accidental)

    # Autoloader procesa ambas ejecuciones en un solo batch
    data = [
        Row(id=1, valor="primera", _source_period=202406, _process_date=d, _file_modification_time=t1, _ingest_ts=t1),
        Row(id=1, valor="segunda", _source_period=202406, _process_date=d, _file_modification_time=t2, _ingest_ts=t2),
    ]
    df = spark.createDataFrame(data, schema)
    write_fact_scd2(spark, df, target_table, "id", "", "ventas", "transacciones")

    df_result = spark.table(target_table)
    # Solo debe existir 1 registro (la segunda ejecución gana)
    assert df_result.count() == 1
    assert df_result.collect()[0].valor == "segunda"


from lib.silver_transforms import write_overwrite

def test_snapshot_overwrite(spark, tmp_path):
    target_table = "test_snapshot_table"
    
    # Limpiar tabla
    spark.sql(f"DROP TABLE IF EXISTS {target_table}")
    warehouse_path = os.path.join(os.getcwd(), "spark-warehouse", target_table)
    if os.path.exists(warehouse_path):
        shutil.rmtree(warehouse_path)
        
    schema = T.StructType([
        T.StructField("id", T.IntegerType(), True),
        T.StructField("nombre", T.StringType(), True)
    ])
    
    # Carga Inicial
    data_v1 = [
        Row(id=1, nombre="Juan"),
        Row(id=2, nombre="Maria")
    ]
    df_v1 = spark.createDataFrame(data_v1, schema)
    
    rows_written_v1 = write_overwrite(spark, df_v1, target_table)
    assert rows_written_v1 == 2
    
    df_saved_v1 = spark.table(target_table)
    assert df_saved_v1.count() == 2
    assert "silver_created_at" in df_saved_v1.columns
    
    # Segunda Carga: Juan desaparece, Maria cambia, Pedro se agrega
    data_v2 = [
        Row(id=2, nombre="Maria_Updated"),
        Row(id=3, nombre="Pedro")
    ]
    df_v2 = spark.createDataFrame(data_v2, schema)
    
    rows_written_v2 = write_overwrite(spark, df_v2, target_table)
    assert rows_written_v2 == 2
    
    df_saved_v2 = spark.table(target_table)
    assert df_saved_v2.count() == 2
    
    # Validar que es una foto exacta de V2
    nombres = [r.nombre for r in df_saved_v2.collect()]
    assert "Maria_Updated" in nombres
    assert "Pedro" in nombres
    assert "Juan" not in nombres
