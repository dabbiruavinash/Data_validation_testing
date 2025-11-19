def test_basic_assertions():
    """Test basic assertion types"""
    # Equality assertions
    assert 5 + 3 == 8
    assert "hello".upper() == "HELLO"
    assert [1, 2, 3] == [1, 2, 3]
    
    # Inequality assertions
    assert 5 != 3
    assert "hello" != "world"
    
    # Boolean assertions
    assert True
    assert not False
    
    # Membership assertions
    assert 3 in [1, 2, 3]
    assert "a" in "apple"
    assert 10 not in [1, 2, 3]
    
    # Type assertions
    assert isinstance("hello", str)
    assert isinstance(42, int)
    assert not isinstance(3.14, int)
    
    # Comparison assertions
    assert 5 > 3
    assert 3 < 5
    assert 5 >= 5
    assert 3 <= 5

def test_exception_assertions():
    """Test assertions for exceptions"""
    # Check if specific exception is raised
    with pytest.raises(ValueError):
        int("invalid")
    
    # Check exception message
    with pytest.raises(ValueError, match="invalid literal"):
        int("invalid")
    
    # Check specific exception properties
    with pytest.raises(ZeroDivisionError) as exc_info:
        1 / 0
    assert "division by zero" in str(exc_info.value)

def test_collection_assertions():
    """Test assertions for collections"""
    numbers = [1, 2, 3, 4, 5]
    
    # List assertions
    assert len(numbers) == 5
    assert numbers[0] == 1
    assert numbers[-1] == 5
    
    # Set assertions
    unique_numbers = {1, 2, 2, 3, 3, 3}
    assert len(unique_numbers) == 3
    assert 2 in unique_numbers
    
    # Dictionary assertions
    person = {"name": "John", "age": 30}
    assert person["name"] == "John"
    assert "age" in person
    assert "city" not in person

def test_floating_point_assertions():
    """Test assertions for floating point numbers with tolerance"""
    result = 0.1 + 0.2
    
    # Direct comparison (might fail due to floating point precision)
    # assert result == 0.3  # This might fail!
    
    # Using pytest.approx for floating point comparison
    assert result == pytest.approx(0.3)
    assert result == pytest.approx(0.3, abs=1e-10)