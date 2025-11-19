from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, DateType, TimestampType

# Source Schema (e.g., from CSV/JSON files)
SOURCE_SCHEMA = StructType([
    StructField("customer_id", IntegerType(), True),
    StructField("customer_name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("age", IntegerType(), True),
    StructField("salary", DoubleType(), True),
    StructField("city", StringType(), True),
    StructField("registration_date", DateType(), True),
    StructField("last_login", TimestampType(), True),
    StructField("status", StringType(), True)
])

# Target Schema (after ETL processing)
TARGET_SCHEMA = StructType([
    StructField("customer_id", IntegerType(), False),  # Not nullable after ETL
    StructField("customer_name", StringType(), False), # Not nullable after ETL
    StructField("email", StringType(), False),         # Not nullable after ETL
    StructField("age", IntegerType(), True),
    StructField("salary", DoubleType(), True),
    StructField("city", StringType(), True),
    StructField("registration_year", IntegerType(), True),  # Derived field
    StructField("last_login_date", DateType(), True),       # Derived field
    StructField("customer_segment", StringType(), True),    # Derived field
    StructField("is_active", BooleanType(), True),          # Derived field
    StructField("etl_processed_timestamp", TimestampType(), False)
])