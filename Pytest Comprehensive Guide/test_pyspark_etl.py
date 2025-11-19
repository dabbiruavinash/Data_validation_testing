# test_pyspark_etl.py
"""
Test cases for PySpark ETL operations
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, upper

class TestPySparkETL:
    """Test cases for ETL operations"""
    
    def test_data_extraction(self, spark_session):
        """Test case: Data extraction from source"""
        # Arrange
        source_data = [("John", "IT"), ("Jane", "HR")]
        source_df = spark_session.createDataFrame(source_data, ["name", "department"])
        
        # Act
        extracted_count = source_df.count()
        
        # Assert
        assert extracted_count == 2
        assert source_df.columns == ["name", "department"]
    
    def test_data_transformation(self, spark_session):
        """Test case: Data transformation logic"""
        # Arrange
        source_data = [("john", "it"), ("jane", "hr")]
        source_df = spark_session.createDataFrame(source_data, ["name", "department"])
        
        # Act
        transformed_df = source_df.withColumn("name_upper", upper(col("name")))
        
        # Assert
        assert "name_upper" in transformed_df.columns
        result = transformed_df.filter(col("name") == "john").select("name_upper").first()[0]
        assert result == "JOHN"
    
    def test_data_validation(self, spark_session):
        """Test case: Data validation rules"""
        # Arrange
        data = [("John", 25), ("Jane", None), ("Bob", 30)]  # One null value
        df = spark_session.createDataFrame(data, ["name", "age"])
        
        # Act
        null_count = df.filter(col("age").isNull()).count()
        
        # Assert
        assert null_count == 1
    
    @pytest.mark.parametrize("input_data,expected_count", [
        ([("A", 1), ("B", 2)], 2),
        ([], 0),
        ([("X", 1), ("Y", 2), ("Z", 3)], 3)
    ])
    def test_dataframe_count_parametrized(self, spark_session, input_data, expected_count):
        """Parameterized test case for DataFrame counts"""
        # Arrange
        df = spark_session.createDataFrame(input_data, ["col1", "col2"])
        
        # Act
        actual_count = df.count()
        
        # Assert
        assert actual_count == expected_count