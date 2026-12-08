import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    sessao = (
        SparkSession.builder.master("local[1]")
        .appName("testes-qualidade")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield sessao
    sessao.stop()