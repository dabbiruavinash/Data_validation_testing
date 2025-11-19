import pytest
from src.etl_process import ETLProcessor
from src.validators import DataValidator
from src.schemas import TARGET_SCHEMA

class TestETLProcess:
    
    def test_etl_transformation(self, spark_session, sample_source_data):
        """Test ETL transformation logic"""
        etl_processor = ETLProcessor(spark_session)
        validator = DataValidator(spark_session)
        
        # Apply transformations
        transformed_df = etl_processor.transform_data(sample_source_data)
        
        # Validate schema
        schema_valid, schema_result = validator.validate_schema(transformed_df, TARGET_SCHEMA)
        assert schema_valid == True
        
        # Verify derived fields
        premium_customers = transformed_df.filter(transformed_df.customer_segment == "Premium").count()
        standard_customers = transformed_df.filter(transformed_df.customer_segment == "Standard").count()
        basic_customers = transformed_df.filter(transformed_df.customer_segment == "Basic").count()
        
        assert premium_customers > 0
        assert standard_customers > 0
        assert basic_customers > 0
        
        # Verify active customers
        active_customers = transformed_df.filter(transformed_df.is_active == True).count()
        assert active_customers > 0
    
    def test_etl_complete_process(self, spark_session, tmp_path):
        """Test complete ETL process with file I/O"""
        etl_processor = ETLProcessor(spark_session)
        validator = DataValidator(spark_session)
        
        # Create temporary source file
        source_path = tmp_path / "source_data.csv"
        target_path = tmp_path / "target_data"
        
        # Create sample source data
        sample_data = """customer_id,customer_name,email,age,salary,city,registration_date,last_login,status
1,John Doe,john@email.com,30,75000.0,New York,2020-01-15,2023-10-01 10:30:00,active
2,Jane Smith,jane@email.com,25,120000.0,Los Angeles,2019-05-20,2023-10-02 14:45:00,active
3,Bob Johnson,bob@email.com,35,45000.0,Chicago,2021-03-10,2023-09-28 09:15:00,inactive"""
        
        with open(source_path, 'w') as f:
            f.write(sample_data)
        
        # Run ETL process
        transformed_df = etl_processor.run_etl(str(source_path), str(target_path))
        
        # Validate results
        assert transformed_df.count() == 3
        
        # Validate schema
        schema_valid, schema_result = validator.validate_schema(transformed_df, TARGET_SCHEMA)
        assert schema_valid == True
        
        # Validate no nulls in critical columns
        non_nullable_columns = ["customer_id", "customer_name", "email"]
        null_valid, null_result = validator.validate_null_values(transformed_df, non_nullable_columns)
        assert null_valid == True
    
    def test_etl_data_cleaning(self, spark_session):
        """Test ETL data cleaning functionality"""
        etl_processor = ETLProcessor(spark_session)
        validator = DataValidator(spark_session)
        
        # Create data with invalid records
        from src.schemas import SOURCE_SCHEMA
        from datetime import datetime, date
        
        problematic_data = [
            (1, "John Doe", "john@email.com", 30, 75000.0, "New York", 
             date(2020, 1, 15), datetime(2023, 10, 1, 10, 30, 0), "active"),
            (None, "Invalid Customer", "invalid@email.com", 25, 50000.0, "Chicago",  # Null customer_id
             date(2021, 3, 10), datetime(2023, 9, 28, 9, 15, 0), "active"),
            (3, None, "bob@email.com", 35, 45000.0, "Chicago",  # Null customer_name
             date(2021, 3, 10), datetime(2023, 9, 28, 9, 15, 0), "inactive")
        ]
        
        source_df = spark_session.createDataFrame(problematic_data, SOURCE_SCHEMA)
        
        # Apply transformations (should filter out invalid records)
        transformed_df = etl_processor.transform_data(source_df)
        
        # Only valid records should remain
        assert transformed_df.count() == 1
        assert transformed_df.filter(col("customer_id") == 1).count() == 1