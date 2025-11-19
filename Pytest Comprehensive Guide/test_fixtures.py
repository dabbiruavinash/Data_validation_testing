import pytest

@pytest.fixture
def sample_data():
    """Basic fixture returning sample data"""
    return [1, 2, 3, 4, 5]

@pytest.fixture
def setup_database():
    """Fixture with setup and teardown"""
    # Setup
    print("\nSetting up database connection...")
    db_connection = {"connected": True, "data": []}
    
    yield db_connection  # This is where test runs
    
    # Teardown
    print("Closing database connection...")
    db_connection["connected"] = False

@pytest.fixture(scope="session")
def shared_resource():
    """Session-scoped fixture - created once per test session"""
    print("Creating shared resource...")
    resource = {"id": 1, "data": "shared"}
    yield resource
    print("Cleaning up shared resource...")

@pytest.fixture(scope="module")
def module_data():
    """Module-scoped fixture - created once per test module"""
    print("Setting up module data...")
    return {"module": "data", "count": 0}

def test_with_basic_fixture(sample_data):
    """Test using basic fixture"""
    assert len(sample_data) == 5
    assert sum(sample_data) == 15

def test_with_database_fixture(setup_database):
    """Test using database fixture"""
    assert setup_database["connected"] == True
    setup_database["data"].append("test_data")
    assert "test_data" in setup_database["data"]

def test_shared_resource(shared_resource):
    """Test using session-scoped fixture"""
    assert shared_resource["id"] == 1
    assert shared_resource["data"] == "shared"