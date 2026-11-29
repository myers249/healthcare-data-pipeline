import pytest
from pyspark.sql import SparkSession

@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .appName("TestValidation")
        .master("local[1]")
        .getOrCreate()
    )
    yield session
    session.stop()
