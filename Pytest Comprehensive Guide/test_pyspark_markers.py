import pytest
from pyspark.sql import DataFrame
from pyspark.sql.functions import col

@pytest.mark.integration
class TestIntegration:
    """Integration tests marked with integration marker"""
    
    @pytest.mark.slow
    def test_end_to_end_etl(self, spark_session):
        """Slow end-to-end ETL integration test"""
        # Simulate ETL process
        source_data = [("John", 25), ("Jane", 30)]
        source_df = spark_session.createDataFrame(source_data, ["name", "age"])
        
        # Transformation
        transformed_df = source_df.withColumn("age_next_year", col("age") + 1)
        
        # Validation
        assert transformed_df.count() == 2
        assert "age_next_year" in transformed_df.columns
    
    @pytest.mark.performance
    def test_large_dataframe_performance(self, spark_session):
        """Performance test with larger dataset"""
        # Create larger dataset
        data = [(i, f"user_{i}", i * 1000) for i in range(1000)]
        large_df = spark_session.createDataFrame(data, ["id", "name", "salary"])
        
        # Performance-sensitive operation
        result = large_df.filter(col("salary") > 50000).count()
        
        assert result > 0

@pytest.mark.unit
class TestUnit:
    """Unit tests marked with unit marker"""
    
    def test_dataframe_creation(self, spark_session):
        """Unit test for DataFrame creation"""
        data = [("A", 1), ("B", 2)]
        df = spark_session.createDataFrame(data, ["col1", "col2"])
        
        assert df.count() == 2
        assert df.columns == ["col1", "col2"]
    
    @pytest.mark.fast
    def test_fast_filter(self, sample_employee_data):
        """Fast unit test for filtering"""
        filtered = sample_employee_data.filter(col("salary") > 70000)
        assert filtered.count() == 3

@pytest.mark.validation
class TestValidation:
    """Data validation tests"""
    
    @pytest.mark.parametrize("column,expected_null_count", [
        ("name", 0),
        ("department", 1),
        ("salary", 0),
        ("age", 0)
    ])
    def test_null_validations(self, sample_employee_data, column, expected_null_count):
        """Parameterized null validation tests"""
        null_count = sample_employee_data.filter(col(column).isNull()).count()
        assert null_count == expected_null_count
    
    @pytest.mark.quality_gate
    def test_quality_gate_validation(self, sample_employee_data):
        """Quality gate validation - must pass for deployment"""
        total_count = sample_employee_data.count()
        valid_count = sample_employee_data.filter(
            col("employee_id").isNotNull() & 
            col("name").isNotNull() & 
            col("salary").isNotNull()
        ).count()
        
        # Quality gate: at least 95% of records must be valid
        validity_percentage = (valid_count / total_count) * 100
        assert validity_percentage >= 95.0

@pytest.mark.skipif(sys.platform == "win32", reason="Not supported on Windows")
def test_platform_specific_operations(spark_session):
    """Platform-specific operations (skip on Windows)"""
    # Unix-specific operations
    assert spark_session is not None

@pytest.mark.xfail(reason="Known issue with decimal precision")
def test_decimal_precision_issue(spark_session):
    """Test for known decimal precision issue"""
    from pyspark.sql.types import DecimalType
    from pyspark.sql.functions import lit
    
    df = spark_session.range(1)
    result = df.select(lit(0.1).cast(DecimalType(10, 2))).collect()[0][0]
    
    # This might fail due to known decimal precision issue
    assert result == 0.10

