import pytest
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, lit
from src.validators import DataValidator
from src.schemas import SOURCE_SCHEMA, TARGET_SCHEMA

class TestDataValidation:
    
    def test_schema_validation_success(self, spark_session, sample_source_data):
        """Test successful schema validation"""
        validator = DataValidator(spark_session)
        is_valid, result = validator.validate_schema(sample_source_data, SOURCE_SCHEMA)
        
        assert is_valid == True
        assert result["matches"] == True
        assert len(result["field_differences"]) == 0
    
    def test_schema_validation_failure(self, spark_session, sample_source_data):
        """Test schema validation failure"""
        validator = DataValidator(spark_session)
        
        # Create incorrect schema
        incorrect_schema = SOURCE_SCHEMA.add("extra_field", "string")
        is_valid, result = validator.validate_schema(sample_source_data, incorrect_schema)
        
        assert is_valid == False
        assert result["matches"] == False
        assert len(result["field_differences"]) > 0
    
    def test_null_validation_success(self, spark_session, sample_target_data):
        """Test null validation for non-nullable columns"""
        validator = DataValidator(spark_session)
        non_nullable_columns = ["customer_id", "customer_name", "email"]
        is_valid, result = validator.validate_null_values(sample_target_data, non_nullable_columns)
        
        assert is_valid == True
        assert not result["has_nulls"]
        for column in non_nullable_columns:
            assert result["null_counts"][column] == 0
    
    def test_null_validation_failure(self, spark_session):
        """Test null validation failure"""
        validator = DataValidator(spark_session)
        
        # Create data with nulls in non-nullable columns
        data_with_nulls = [
            (1, "John Doe", None, 30, 75000.0, "New York", 2020, "2023-10-01", "Standard", True, "2023-10-05"),
            (2, None, "jane@email.com", 25, 120000.0, "Los Angeles", 2019, "2023-10-02", "Premium", True, "2023-10-05")
        ]
        df_with_nulls = spark_session.createDataFrame(data_with_nulls, TARGET_SCHEMA)
        
        non_nullable_columns = ["customer_id", "customer_name", "email"]
        is_valid, result = validator.validate_null_values(df_with_nulls, non_nullable_columns)
        
        assert is_valid == False
        assert result["has_nulls"] == True
        assert result["null_counts"]["email"] == 1
        assert result["null_counts"]["customer_name"] == 1
    
    def test_data_quality_rules_validation(self, spark_session, sample_target_data):
        """Test custom data quality rules"""
        validator = DataValidator(spark_session)
        
        quality_rules = {
            "valid_age_range": (col("age") >= 18) & (col("age") <= 100),
            "positive_salary": col("salary") > 0,
            "valid_email_format": col("email").contains("@"),
            "valid_customer_segment": col("customer_segment").isin(["Premium", "Standard", "Basic"])
        }
        
        is_valid, result = validator.validate_data_quality_rules(sample_target_data, quality_rules)
        
        assert is_valid == True
        assert result["total_violations"] == 0
        for rule_name in quality_rules:
            assert result["violations"][rule_name] == 0
    
    def test_uniqueness_validation(self, spark_session, sample_target_data):
        """Test uniqueness validation"""
        validator = DataValidator(spark_session)
        
        unique_columns = ["customer_id", "email"]
        is_valid, result = validator.validate_uniqueness(sample_target_data, unique_columns)
        
        assert is_valid == True
        for column in unique_columns:
            assert result["duplicate_counts"][column] == 0
    
    def test_value_range_validation(self, spark_session, sample_target_data):
        """Test value range validation"""
        validator = DataValidator(spark_session)
        
        range_rules = {
            "age": (18, 100),
            "salary": (0, 1000000),
            "registration_year": (2010, 2023)
        }
        
        is_valid, result = validator.validate_value_ranges(sample_target_data, range_rules)
        
        assert is_valid == True
        for column in range_rules:
            assert result["out_of_range_counts"][column] == 0
    
    def test_referential_integrity_validation(self, spark_session, sample_source_data, sample_target_data):
        """Test referential integrity validation"""
        validator = DataValidator(spark_session)
        
        key_columns = ["customer_id"]
        is_valid, result = validator.validate_referential_integrity(
            sample_target_data, sample_source_data, key_columns
        )
        
        assert is_valid == True
        assert result["orphaned_records_count"] == 0
    
    def test_data_completeness_validation(self, spark_session, sample_source_data, sample_target_data):
        """Test data completeness validation"""
        validator = DataValidator(spark_session)
        
        key_columns = ["customer_id"]
        is_valid, result = validator.validate_data_completeness(
            sample_source_data, sample_target_data, key_columns
        )
        
        assert is_valid == True
        assert result["count_match"] == True
        assert result["distinct_count_match"] == True
        assert result["source_count"] == result["target_count"]
    
    def test_comprehensive_etl_validation(self, spark_session, sample_source_data, sample_target_data):
        """Comprehensive ETL validation test"""
        validator = DataValidator(spark_session)
        
        # 1. Schema Validation
        schema_valid, schema_result = validator.validate_schema(sample_target_data, TARGET_SCHEMA)
        assert schema_valid == True
        
        # 2. Null Validation
        non_nullable_columns = ["customer_id", "customer_name", "email", "etl_processed_timestamp"]
        null_valid, null_result = validator.validate_null_values(sample_target_data, non_nullable_columns)
        assert null_valid == True
        
        # 3. Data Quality Rules
        quality_rules = {
            "valid_age": (col("age") >= 18) & (col("age") <= 100),
            "positive_salary": col("salary") > 0,
            "valid_email": col("email").contains("@"),
            "valid_segment": col("customer_segment").isin(["Premium", "Standard", "Basic"])
        }
        quality_valid, quality_result = validator.validate_data_quality_rules(sample_target_data, quality_rules)
        assert quality_valid == True
        
        # 4. Uniqueness
        unique_valid, unique_result = validator.validate_uniqueness(sample_target_data, ["customer_id"])
        assert unique_valid == True
        
        # 5. Data Completeness
        completeness_valid, completeness_result = validator.validate_data_completeness(
            sample_source_data, sample_target_data, ["customer_id"]
        )
        assert completeness_valid == True
        
        # All validations passed
        assert all([schema_valid, null_valid, quality_valid, unique_valid, completeness_valid])