from pyspark.sql import Row
from pyspark.sql.functions import col

class TestPySparkAssertions:
    """Test PySpark specific assertions"""
    
    def test_dataframe_equality(self, spark_session):
        """Test DataFrame equality assertions"""
        # Arrange
        data1 = [("John", 25), ("Jane", 30)]
        data2 = [("John", 25), ("Jane", 30)]
        
        df1 = spark_session.createDataFrame(data1, ["name", "age"])
        df2 = spark_session.createDataFrame(data2, ["name", "age"])
        
        # Assert DataFrame equality
        assert df1.collect() == df2.collect()
        assert df1.columns == df2.columns
    
    def test_dataframe_content_assertions(self, spark_session):
        """Test DataFrame content assertions"""
        # Arrange
        data = [("IT", 3), ("HR", 2), ("Finance", 1)]
        df = spark_session.createDataFrame(data, ["department", "count"])
        
        # Act
        total_count = df.agg({"count": "sum"}).collect()[0][0]
        dept_count = df.count()
        
        # Assert
        assert total_count == 6
        assert dept_count == 3
        assert "department" in df.columns
        assert "count" in df.columns
    
    def test_dataframe_filter_assertions(self, spark_session):
        """Test DataFrame filter assertions"""
        # Arrange
        data = [("John", 25, "IT"), ("Jane", 30, "HR"), ("Bob", 35, "IT")]
        df = spark_session.createDataFrame(data, ["name", "age", "department"])
        
        # Act
        it_employees = df.filter(col("department") == "IT")
        young_employees = df.filter(col("age") < 30)
        
        # Assert
        assert it_employees.count() == 2
        assert young_employees.count() == 1
        assert it_employees.select("name").collect()[0][0] == "John"
    
    def test_null_value_assertions(self, spark_session):
        """Test null value assertions in DataFrames"""
        # Arrange
        data = [("John", 25), ("Jane", None), ("Bob", 30)]
        df = spark_session.createDataFrame(data, ["name", "age"])
        
        # Act
        null_age_count = df.filter(col("age").isNull()).count()
        non_null_age_count = df.filter(col("age").isNotNull()).count()
        
        # Assert
        assert null_age_count == 1
        assert non_null_age_count == 2
    
    def test_schema_assertions(self, spark_session):
        """Test DataFrame schema assertions"""
        from pyspark.sql.types import StructType, StructField, StringType, IntegerType
        
        # Arrange
        expected_schema = StructType([
            StructField("name", StringType(), True),
            StructField("age", IntegerType(), True)
        ])
        
        data = [("John", 25), ("Jane", 30)]
        df = spark_session.createDataFrame(data, expected_schema)
        
        # Assert
        assert df.schema == expected_schema
        assert str(df.schema["name"].dataType) == "StringType"
        assert str(df.schema["age"].dataType) == "IntegerType"