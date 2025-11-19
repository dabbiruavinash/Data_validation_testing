import pytest
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

@pytest.fixture(scope="session")
def spark_session():
    """Session-scoped Spark session fixture"""
    print("Creating Spark session...")
    spark = SparkSession.builder \
        .appName("TestSession") \
        .master("local[2]") \
        .config("spark.sql.adaptive.enabled", "false") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    
    yield spark
    
    print("Stopping Spark session...")
    spark.stop()

@pytest.fixture
def employee_schema():
    """Fixture for employee schema"""
    return StructType([
        StructField("employee_id", IntegerType(), False),
        StructField("name", StringType(), False),
        StructField("department", StringType(), True),
        StructField("salary", DoubleType(), True),
        StructField("age", IntegerType(), True)
    ])

@pytest.fixture
def sample_employee_data(spark_session, employee_schema):
    """Fixture for sample employee data"""
    data = [
        (1, "John Doe", "IT", 75000.0, 30),
        (2, "Jane Smith", "HR", 65000.0, 28),
        (3, "Bob Johnson", "IT", 80000.0, 35),
        (4, "Alice Brown", "Finance", 90000.0, 32),
        (5, "Charlie Wilson", None, 55000.0, 25)  # Missing department
    ]
    return spark_session.createDataFrame(data, employee_schema)

@pytest.fixture
def department_data(spark_session):
    """Fixture for department reference data"""
    data = [("IT", "Technology"), ("HR", "Human Resources"), ("Finance", "Finance")]
    return spark_session.createDataFrame(data, ["dept_code", "dept_name"])

@pytest.fixture
def null_check_data(spark_session):
    """Fixture for testing null values"""
    data = [
        ("John", 25, "john@email.com"),
        (None, 30, "jane@email.com"),  # Null name
        ("Bob", None, "bob@email.com"),  # Null age
        ("Alice", 35, None)  # Null email
    ]
    return spark_session.createDataFrame(data, ["name", "age", "email"])

class TestPySparkWithFixtures:
    """Tests using PySpark fixtures"""
    
    def test_employee_count(self, sample_employee_data):
        """Test employee data count"""
        assert sample_employee_data.count() == 5
    
    def test_employee_schema(self, sample_employee_data, employee_schema):
        """Test employee data schema"""
        assert sample_employee_data.schema == employee_schema
    
    def test_department_join(self, sample_employee_data, department_data):
        """Test joining employee and department data"""
        from pyspark.sql.functions import col
        
        joined_df = sample_employee_data.alias("emp").join(
            department_data.alias("dept"),
            col("emp.department") == col("dept.dept_code"),
            "left"
        )
        
        assert joined_df.count() == 5
        assert "dept_name" in joined_df.columns
    
    def test_null_analysis(self, null_check_data):
        """Test null value analysis"""
        from pyspark.sql.functions import col, count, when
        
        null_counts = null_check_data.select([
            count(when(col(c).isNull(), c)).alias(c) 
            for c in null_check_data.columns
        ]).collect()[0]
        
        assert null_counts["name"] == 1
        assert null_counts["age"] == 1
        assert null_counts["email"] == 1

# Fixture with parameters
@pytest.fixture(params=["csv", "parquet", "json"])
def file_format(request):
    """Parameterized fixture for different file formats"""
    return request.param

def test_file_formats(spark_session, file_format, tmp_path):
    """Test different file formats using parameterized fixture"""
    data = [("John", 25), ("Jane", 30)]
    df = spark_session.createDataFrame(data, ["name", "age"])
    
    file_path = tmp_path / f"test_data.{file_format}"
    
    # Write and read based on format
    if file_format == "csv":
        df.write.csv(str(file_path), header=True)
        read_df = spark_session.read.csv(str(file_path), header=True)
    elif file_format == "parquet":
        df.write.parquet(str(file_path))
        read_df = spark_session.read.parquet(str(file_path))
    elif file_format == "json":
        df.write.json(str(file_path))
        read_df = spark_session.read.json(str(file_path))
    
    assert read_df.count() == 2