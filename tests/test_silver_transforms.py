import pytest
from pyspark.sql import Row
from pyspark.sql import types as T
from lib.silver_transforms import flatten_structs_recursive

def test_flatten_structs_recursive_empty_cols(spark):
    schema = T.StructType([
        T.StructField("id", T.IntegerType(), True),
        T.StructField("nested", T.StructType([
            T.StructField("name", T.StringType(), True),
            T.StructField("age", T.IntegerType(), True)
        ]), True)
    ])
    
    data = [Row(id=1, nested=Row(name="John", age=30))]
    df = spark.createDataFrame(data, schema)
    
    # si pasamos [], no debería hacer nada para evitar explosión cartesiana
    result_df = flatten_structs_recursive(df, [])
    
    assert "nested" in result_df.columns
    assert "nested_name" not in result_df.columns

def test_flatten_structs_recursive_specific_cols(spark):
    schema = T.StructType([
        T.StructField("id", T.IntegerType(), True),
        T.StructField("nested", T.StructType([
            T.StructField("name", T.StringType(), True),
            T.StructField("age", T.IntegerType(), True)
        ]), True)
    ])
    
    data = [Row(id=1, nested=Row(name="John", age=30))]
    df = spark.createDataFrame(data, schema)
    
    result_df = flatten_structs_recursive(df, ["nested"], drop_struct=True)
    
    assert "nested" not in result_df.columns
    assert "nested_name" in result_df.columns
    assert "nested_age" in result_df.columns
    
    result = result_df.collect()
    assert result[0].nested_name == "John"
    assert result[0].nested_age == 30

from lib.silver_transforms import apply_not_null_rules, apply_cast_map

def test_apply_not_null_rules(spark):
    schema = T.StructType([
        T.StructField("id", T.IntegerType(), True),
        T.StructField("nombre", T.StringType(), True)
    ])
    
    # Fila 1: Todo OK. Fila 2: id es Nulo. Fila 3: nombre es Nulo.
    data = [
        Row(id=1, nombre="Juan"),
        Row(id=None, nombre="Maria"),
        Row(id=3, nombre=None)
    ]
    df = spark.createDataFrame(data, schema)
    
    dq_rules = {"not_null": ["id", "nombre"]}
    valid_df, rejected_df = apply_not_null_rules(df, dq_rules)
    
    # valid_df debe tener solo la fila 1
    assert valid_df.count() == 1
    assert valid_df.collect()[0].id == 1
    
    # rejected_df debe tener las filas 2 y 3
    assert rejected_df.count() == 2
    rejected = rejected_df.collect()
    
    # Debe inyectar la columna _error_reason describiendo qué falló
    assert "_error_reason" in rejected_df.columns
    assert "id" in rejected[0]._error_reason
    assert "nombre" in rejected[1]._error_reason

def test_apply_cast_map(spark):
    schema = T.StructType([
        T.StructField("fecha_str", T.StringType(), True),
        T.StructField("edad_str", T.StringType(), True),
        T.StructField("epoch_str", T.StringType(), True)
    ])
    data = [Row(fecha_str="2024-01-01", edad_str="30", epoch_str="1674604800000")]
    df = spark.createDataFrame(data, schema)
    
    cast_map = {
        "fecha_str": "date",
        "edad_str": "int",
        "epoch_str": "timestamp_ms"
    }
    
    result_df = apply_cast_map(df, cast_map)
    
    dtypes = dict(result_df.dtypes)
    assert dtypes["fecha_str"] == "date"
    assert dtypes["edad_str"] == "int"
    assert dtypes["epoch_str"] == "timestamp"
    
    result = result_df.collect()
    assert result[0].edad_str == 30
    assert result[0].epoch_str is not None

from lib.silver_transforms import apply_rename_map, apply_silver_transformations
import json

def test_apply_rename_map(spark, caplog):
    import logging
    schema = T.StructType([
        T.StructField("id_cliente", T.IntegerType(), True),
        T.StructField("nom_cliente", T.StringType(), True)
    ])
    data = [Row(id_cliente=1, nom_cliente="Juan")]
    df = spark.createDataFrame(data, schema)
    
    # rename_map tiene una columna real (nom_cliente -> nombre) y una inexistente (edad_cliente -> edad)
    rename_map = {
        "nom_cliente": "nombre",
        "edad_cliente": "edad"
    }
    
    with caplog.at_level(logging.WARNING, logger="silver_transforms"):
        result_df = apply_rename_map(df, rename_map)
        
    cols = result_df.columns
    assert "nombre" in cols
    assert "nom_cliente" not in cols
    assert "edad" not in cols # No se renombró ni se creó porque no existía
    
    # Validar que se emitió el warning
    assert any("no se encuentra en el DataFrame" in record.message for record in caplog.records)

def test_apply_silver_transformations(spark):
    schema = T.StructType([
        T.StructField("id_cliente", T.IntegerType(), True),
        T.StructField("edad_str", T.StringType(), True),
        T.StructField("struct_data", T.StructType([
            T.StructField("nested_name", T.StringType(), True)
        ]), True)
    ])
    data = [
        Row(id_cliente=1, edad_str="30", struct_data=Row(nested_name="Juan")),
        Row(id_cliente=2, edad_str=None, struct_data=Row(nested_name="Maria")),
        Row(id_cliente=None, edad_str="25", struct_data=Row(nested_name="Ana")) # id nulo, debería fallar DQ
    ]
    df = spark.createDataFrame(data, schema)
    
    cfg = {
        "rename_map_json": json.dumps({"struct_data_nested_name": "nombre"}),
        "cast_map_json": json.dumps({"edad_str": "int"}),
        "dq_rules_json": json.dumps({"not_null": ["id_cliente"]})
    }
    
    result_df = apply_silver_transformations(df, cfg)
    cols = result_df.columns
    
    # Assert flatten recursive worked
    assert "struct_data" not in cols
    
    # Assert rename map worked
    assert "nombre" in cols
    
    # Assert cast map worked
    dtypes = dict(result_df.dtypes)
    assert dtypes["edad_str"] == "int"
    
    # Assert DQ rules worked (removed row with id_cliente = None)
    assert result_df.count() == 2

from lib.silver_transforms import filter_latest_snapshot, deduplicate, _deduplicate_fact_history
import datetime


def test_filter_latest_snapshot_with_source_period(spark):
    """_source_period es la primera prioridad: aunque process_date sea mayor, gana el periodo más reciente."""
    schema = T.StructType([
        T.StructField("id", T.IntegerType(), True),
        T.StructField("_source_period", T.IntegerType(), True),
        T.StructField("_process_date", T.DateType(), True),
        T.StructField("_file_modification_time", T.TimestampType(), True),
        T.StructField("_ingest_ts", T.TimestampType(), True)
    ])
    
    d1 = datetime.date(2024, 6, 22)
    t1 = datetime.datetime(2024, 6, 22, 10, 0, 0)
    t2 = datetime.datetime(2024, 6, 22, 11, 0, 0)
    i1 = datetime.datetime(2024, 6, 22, 12, 0, 0)
    i2 = datetime.datetime(2024, 6, 22, 13, 0, 0)

    data = [
        Row(id=1, _source_period=202403, _process_date=d1, _file_modification_time=t1, _ingest_ts=i1),  # Pierde por periodo
        Row(id=2, _source_period=202406, _process_date=d1, _file_modification_time=t1, _ingest_ts=i1),  # Pierde por file_mod
        Row(id=3, _source_period=202406, _process_date=d1, _file_modification_time=t2, _ingest_ts=i1),  # Pierde por ingest_ts
        Row(id=4, _source_period=202406, _process_date=d1, _file_modification_time=t2, _ingest_ts=i2),  # GANADOR
    ]
    df = spark.createDataFrame(data, schema)

    res = filter_latest_snapshot(df)
    assert res.count() == 1
    assert res.collect()[0].id == 4


def test_filter_latest_snapshot_no_source_period(spark):
    """Sin _source_period (snapshot sin periodo), el orden cae a process_date > file_mod > ingest_ts."""
    schema = T.StructType([
        T.StructField("id", T.IntegerType(), True),
        T.StructField("_process_date", T.DateType(), True),
        T.StructField("_file_modification_time", T.TimestampType(), True),
        T.StructField("_ingest_ts", T.TimestampType(), True)
    ])

    d1 = datetime.date(2024, 1, 1)
    d2 = datetime.date(2024, 1, 2)
    t1 = datetime.datetime(2024, 1, 2, 10, 0, 0)
    t2 = datetime.datetime(2024, 1, 2, 11, 0, 0)
    i1 = datetime.datetime(2024, 1, 2, 12, 0, 0)
    i2 = datetime.datetime(2024, 1, 2, 13, 0, 0)

    data = [
        Row(id=1, _process_date=d1, _file_modification_time=t1, _ingest_ts=i1),
        Row(id=2, _process_date=d2, _file_modification_time=t1, _ingest_ts=i1),
        Row(id=3, _process_date=d2, _file_modification_time=t2, _ingest_ts=i1),
        Row(id=4, _process_date=d2, _file_modification_time=t2, _ingest_ts=i2)  # GANADOR
    ]
    df = spark.createDataFrame(data, schema)

    res = filter_latest_snapshot(df)
    assert res.count() == 1
    assert res.collect()[0].id == 4


def test_deduplicate_defaults_with_source_period(spark):
    """La deduplicación por PK respeta el orden: _source_period > _process_date > _file_mod > _ingest_ts."""
    schema = T.StructType([
        T.StructField("pk", T.IntegerType(), True),
        T.StructField("val", T.StringType(), True),
        T.StructField("_source_period", T.IntegerType(), True),
        T.StructField("_process_date", T.DateType(), True),
        T.StructField("_file_modification_time", T.TimestampType(), True),
        T.StructField("_ingest_ts", T.TimestampType(), True)
    ])

    d1 = datetime.date(2024, 6, 22)
    t1 = datetime.datetime(2024, 6, 22, 10, 0, 0)
    t2 = datetime.datetime(2024, 6, 22, 11, 0, 0)
    i1 = datetime.datetime(2024, 6, 22, 12, 0, 0)
    i2 = datetime.datetime(2024, 6, 22, 13, 0, 0)

    data = [
        Row(pk=1, val="old_period",  _source_period=202403, _process_date=d1, _file_modification_time=t2, _ingest_ts=i2),
        Row(pk=1, val="new_file",    _source_period=202406, _process_date=d1, _file_modification_time=t1, _ingest_ts=i1),
        Row(pk=1, val="new_ingest",  _source_period=202406, _process_date=d1, _file_modification_time=t2, _ingest_ts=i1),
        Row(pk=1, val="WINNER",      _source_period=202406, _process_date=d1, _file_modification_time=t2, _ingest_ts=i2),
    ]
    df = spark.createDataFrame(data, schema)

    res = deduplicate(df, "pk", None)
    assert res.count() == 1
    assert res.collect()[0].val == "WINNER"


def test_deduplicate_fact_history_preserves_periods(spark):
    """
    _deduplicate_fact_history mantiene la historia entre periodos distintos
    pero elimina la doble ejecución de ADF dentro del mismo (pk, periodo, process_date).
    """
    schema = T.StructType([
        T.StructField("pk", T.IntegerType(), True),
        T.StructField("val", T.StringType(), True),
        T.StructField("_source_period", T.IntegerType(), True),
        T.StructField("_process_date", T.DateType(), True),
        T.StructField("_file_modification_time", T.TimestampType(), True),
        T.StructField("_ingest_ts", T.TimestampType(), True)
    ])

    d = datetime.date(2024, 6, 22)
    t1 = datetime.datetime(2024, 6, 22, 10, 0, 0)  # primera ejecución ADF
    t2 = datetime.datetime(2024, 6, 22, 11, 0, 0)  # segunda ejecución ADF (error)
    i1 = datetime.datetime(2024, 6, 22, 12, 0, 0)
    i2 = datetime.datetime(2024, 6, 22, 13, 0, 0)

    data = [
        # Periodo 202404 - unico registro, debe sobrevivir
        Row(pk=1, val="abr_ok",      _source_period=202404, _process_date=d, _file_modification_time=t1, _ingest_ts=i1),
        # Periodo 202406 - ADF se ejecutó dos veces: sobrevive solo el segundo (t2, i2)
        Row(pk=1, val="jun_primera", _source_period=202406, _process_date=d, _file_modification_time=t1, _ingest_ts=i1),
        Row(pk=1, val="jun_segunda", _source_period=202406, _process_date=d, _file_modification_time=t2, _ingest_ts=i2),
    ]
    df = spark.createDataFrame(data, schema)

    res = _deduplicate_fact_history(df, "pk")
    rows = {r._source_period: r.val for r in res.collect()}

    # Deben existir exactamente 2 filas (una por periodo)
    assert res.count() == 2
    assert rows[202404] == "abr_ok"
    assert rows[202406] == "jun_segunda"  # Solo la ejecución más reciente de ADF
