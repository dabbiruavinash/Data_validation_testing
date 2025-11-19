from pyspark.sql import SparkSession
import pytest

class TestPySparkOperations:
    """Test PySpark DataFrame operations"""
    
    @pytest.fixture
    def spark_session(self):
        """Fixture to create Spark session"""
        return SparkSession.builder \
            .appName("TestSession") \
            .master("local[2]") \
            .getOrCreate()
    
    @pytest.fixture
    def sample_dataframe(self, spark_session):
        """Fixture to create sample DataFrame"""
        data = [("John", 25), ("Jane", 30), ("Bob", 35)]
        columns = ["name", "age"]
        return spark_session.createDataFrame(data, columns)
    
    def test_dataframe_count(self, sample_dataframe):
        """Test DataFrame count operation"""
        assert sample_dataframe.count() == 3
    
    def test_dataframe_columns(self, sample_dataframe):
        """Test DataFrame columns"""
        expected_columns = ["name", "age"]
        assert sample_dataframe.columns == expected_columns
    
    def test_dataframe_filter(self, sample_dataframe):
        """Test DataFrame filter operation"""
        from pyspark.sql.functions import col
        filtered_df = sample_dataframe.filter(col("age") > 30)
        assert filtered_df.count() == 1