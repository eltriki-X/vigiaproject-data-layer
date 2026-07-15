import pytest
import os
import sys
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

# Añadir src/ al sys.path para poder importar los módulos libremente en los tests
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../src')))

builder = (
    SparkSession.builder
    .master("local[1]")
    .appName("pytest-pyspark-local-testing")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
spark_session_instance = configure_spark_with_delta_pip(builder).getOrCreate()

@pytest.fixture(scope="session")
def spark():
    """
    Fixture que levanta una SparkSession en modo local para usar en todos los tests.
    Scope='session' garantiza que se levanta solo una vez por ejecución de pytest.
    """
    yield spark_session_instance
    
    spark_session_instance.stop()
