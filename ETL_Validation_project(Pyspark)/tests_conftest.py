import pytest
from pyspark.sql import SparkSession
import os

@pytest.fixture(scope="session")
def spark_session():
    """Create Spark session for testing"""
    spark = SparkSession.builder \
        .appName("ETLValidationTests") \
        .master("local[2]") \
        .config("spark.sql.adaptive.enabled", "false") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    
    yield spark
    
    spark.stop()

@pytest.fixture
def sample_source_data(spark_session):
    """Create sample source data for testing"""
    from src.schemas import SOURCE_SCHEMA
    from datetime import datetime, date
    
    data = [
        (1, "John Doe", "john@email.com", 30, 75000.0, "New York", 
         date(2020, 1, 15), datetime(2023, 10, 1, 10, 30, 0), "active"),
        (2, "Jane Smith", "jane@email.com", 25, 120000.0, "Los Angeles", 
         date(2019, 5, 20), datetime(2023, 10, 2, 14, 45, 0), "active"),
        (3, "Bob Johnson", "bob@email.com", 35, 45000.0, "Chicago", 
         date(2021, 3, 10), datetime(2023, 9, 28, 9, 15, 0), "inactive"),
        (4, "Alice Brown", "alice@email.com", 28, 80000.0, "Miami", 
         date(2022, 7, 5), datetime(2023, 10, 3, 16, 20, 0), "active"),
        (5, "Charlie Wilson", "charlie@email.com", 40, 95000.0, "Seattle", 
         date(2018, 11, 30), datetime(2023, 9, 30, 11, 0, 0), "active")
    ]
    
    return spark_session.createDataFrame(data, SOURCE_SCHEMA)

@pytest.fixture
def sample_target_data(spark_session):
    """Create sample target data for testing"""
    from src.schemas import TARGET_SCHEMA
    from datetime import datetime, date
    
    data = [
        (1, "John Doe", "john@email.com", 30, 75000.0, "New York", 
         2020, date(2023, 10, 1), "Standard", True, datetime(2023, 10, 5, 10, 0, 0)),
        (2, "Jane Smith", "jane@email.com", 25, 120000.0, "Los Angeles", 
         2019, date(2023, 10, 2), "Premium", True, datetime(2023, 10, 5, 10, 0, 0)),
        (3, "Bob Johnson", "bob@email.com", 35, 45000.0, "Chicago", 
         2021, date(2023, 9, 28), "Basic", False, datetime(2023, 10, 5, 10, 0, 0)),
        (4, "Alice Brown", "alice@email.com", 28, 80000.0, "Miami", 
         2022, date(2023, 10, 3), "Standard", True, datetime(2023, 10, 5, 10, 0, 0)),
        (5, "Charlie Wilson", "charlie@email.com", 40, 95000.0, "Seattle", 
         2018, date(2023, 9, 30), "Standard", True, datetime(2023, 10, 5, 10, 0, 0))
    ]
    
    return spark_session.createDataFrame(data, TARGET_SCHEMA)