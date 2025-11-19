from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col,count,when,isnan,isnull
from typing import Dict,List,Tuple,Optional
import logging

class DataValidator:
      def __init__(self, spark_session : SparkSession):
             self.spark = spark_session
             self.logger = logger.getLogger(__name__)

      def validate_schema(self, df: DataFrame, expected_schema: StructType) -> Tuple[bool, Dict]:
             validate_result = {
                  "expected_schema" : str(expected_schema),
                  "actual_schema" : str(df.schema),
                  "matches" : df.schema == expected_schema,
                  "field_differences" : []
              }

              if not validation_result["matches"]:
                  expected_fields = {field.name : field for field in expected_schema}
                  actual_fields = {field.name : field for field in df.schema}
 
                  for field_name, expected_field in expected_fields.items():
                        if field_name not in actual_fields:
                           validation_result["field_differences"].append(f"Missing field : {field_name}")
                        elif actual_fields[field_name] != expected_fields:
                           validation_result["field_differences"].append(f"Missing field: {field_name}")
                  
                  for field_name is actual_fields:
                        if field_name not in expected_fields:
                           validation_result["field_differences"].append(f"Extra field: {field_name}")
       
       return validation_result["matches"], validation_result

       def validate_null_value(self, df: DataFrame, non_nullable_columns: List[str]) -> Tuple[bool, Dict]:
               validation_result = {
                    "non_nullable_columns" : non_nullable_columns,
                    "null_counts" : { },
                    "has_nulls" : False }

               for column in non_nullable_columns:
                     null_count = df.filter(col(column).isNull()).count()
                     validation_result["null_counts"][column] = null_count
                     if null_count > 0:
                        validation_result["has_nulls"] = True

        return not validation_result["has_nulls"], validation_result

        def validate_data_quality_rules(self, df : DataFrame, rules: Dict) -> Tuple[bool, Dict]:
               validation_result = {
                    "rules" : rules,
                    "violations" : { },
                    "total_violations" : 0 }
               
               for rule_name, rule_condition in rules.items():
                   violation_count = df.filter(~rule_condition).count()
                   validation_result["violations"][rule_name] = voilation_count
                   validation_result["total_violations"] += violation_count
        return validation_result["total_violations"] == 0, validation_result

        def validate_uniqueness(self, df: DataFrame, unique_columns: List[str]) -> Tuple[bool, Dict]:
        """Validate uniqueness of specified columns"""
        validation_result = {
            "unique_columns": unique_columns,
            "duplicate_counts": {}
        }
        
        for column in unique_columns:
            total_count = df.count()
            distinct_count = df.select(column).distinct().count()
            duplicate_count = total_count - distinct_count
            validation_result["duplicate_counts"][column] = duplicate_count
        
        has_duplicates = any(count > 0 for count in validation_result["duplicate_counts"].values())
        return not has_duplicates, validation_result

        def validate_uniqueness(self, df: DataFrame, unique_columns: List[str]) -> Tuple[bool, Dict]:
        """Validate uniqueness of specified columns"""
        validation_result = {
            "unique_columns": unique_columns,
            "duplicate_counts": {}
        }
        
        for column in unique_columns:
            total_count = df.count()
            distinct_count = df.select(column).distinct().count()
            duplicate_count = total_count - distinct_count
            validation_result["duplicate_counts"][column] = duplicate_count
        
        has_duplicates = any(count > 0 for count in validation_result["duplicate_counts"].values())
        return not has_duplicates, validation_result
    
          def validate_value_ranges(self, df: DataFrame, range_rules: Dict) -> Tuple[bool, Dict]:
        """Validate value ranges for numeric columns"""
        validation_result = {
            "range_rules": range_rules,
            "out_of_range_counts": {}
        }
        
        for column, (min_val, max_val) in range_rules.items():
            out_of_range_count = df.filter(
                (col(column) < min_val) | (col(column) > max_val)
            ).count()
            validation_result["out_of_range_counts"][column] = out_of_range_count
        
        has_out_of_range = any(count > 0 for count in validation_result["out_of_range_counts"].values())
        return not has_out_of_range, validation_result
 
        def validate_referential_integrity(self, df: DataFrame, reference_df: DataFrame, 
                                     key_columns: List[str]) -> Tuple[bool, Dict]:
        """Validate referential integrity between two DataFrames"""
        validation_result = {
            "key_columns": key_columns,
            "orphaned_records_count": 0
        }
        
        # Find records in df that don't exist in reference_df
        join_condition = " AND ".join([f"df.{col} = ref.{col}" for col in key_columns])
        orphaned_df = df.alias("df").join(
            reference_df.alias("ref"), 
            join_condition, 
            "left_anti"
        )
        
        validation_result["orphaned_records_count"] = orphaned_df.count()
        return validation_result["orphaned_records_count"] == 0, validation_result

        def validate_data_completeness(self, source_df: DataFrame, target_df: DataFrame, 
                                 key_columns: List[str]) -> Tuple[bool, Dict]:
        """Validate no data loss during ETL process"""
        validation_result = {
            "source_count": source_df.count(),
            "target_count": target_df.count(),
            "source_distinct_count": source_df.select(key_columns).distinct().count(),
            "target_distinct_count": target_df.select(key_columns).distinct().count()
        }
        
        validation_result["count_match"] = (
            validation_result["source_count"] == validation_result["target_count"]
        )
        validation_result["distinct_count_match"] = (
            validation_result["source_distinct_count"] == validation_result["target_distinct_count"]
        )
        
        return (validation_result["count_match"] and 
                validation_result["distinct_count_match"]), validation_result
