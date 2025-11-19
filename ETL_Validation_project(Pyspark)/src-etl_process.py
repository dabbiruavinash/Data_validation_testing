from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col,year,date_format, when, current_timestamp, regexp_extract
from pyspark.sql.types import BooleanType
import logging

class ETLProcessor:
      def __init__(self, spark_session: SparkSession):
             self.spark = spark_session
             self.logger = logging.getLogger(__name__)

      def extract_data(self, source_path: str) -> DataFrame:
             self.logger.info(f"Extracting data from {source_path}")
             return self.spark.read.schema(SOURCE_SCHEMA).option("header", "true").csv(source_path)

       def transform_data(self, source_df: DataFrame) -> DataFrame:
             self.logger.info("Applying transformations")

             transformed_df = source_df
                   .filter(col("customer_id").isNotNull())
                   .filter(col("customer_name").isNotNull())
                   .filter(col("email").isNotNull())
                   .withColumn("registration_year", year(col("registration_date")))
                   .withColumn("last_login_date", date_format(col("last_login"), "yyyy-MM-dd").cast("date"))
                   .withColumn("customer_segment", when(col("salary") > 100000, "Premium").when(col("salary") > 50000, "Standard").otherwise("Basic"))
                   .withColumn("is_active", col("status") == "active")
                   .withColumn("etl_processed_timestamp", current_timestamp())
                   .drop("registration_date", "last_login", "status")
         
         return transformed_df 

       def load_data(self, transformed_df : DataFrame, target_path: str):
              self.logger.info(f"Loading data to {target_path}")
              transformed_df.write.mode("overwrite").parquet(target_path)

       def run_etl(self, source_path: str, target_path: str) -> DataFrame:
              source_df = self.extract_data(soruce_path)
              transformed_df = self.transform_data(source_df)
              self.load_data(transformed_df, target_path)
              return transformed_df