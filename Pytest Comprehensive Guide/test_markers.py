import pytest
import sys

@pytest.mark.smoke
def test_smoke_functionality():
    """Smoke test - basic functionality check"""
    assert 1 + 1 == 2

@pytest.mark.regression
def test_regression_bug_fix():
    """Regression test for previously fixed bug"""
    assert "hello".replace("h", "j") == "jello"

@pytest.mark.slow
def test_slow_integration():
    """Slow integration test"""
    import time
    time.sleep(2)  # Simulate slow operation
    assert True

@pytest.mark.skip(reason="Feature not implemented yet")
def test_skipped_feature():
    """This test is skipped because feature isn't ready"""
    assert False

@pytest.mark.skipif(sys.version_info < (3, 8), reason="Requires Python 3.8+")
def test_python_version_specific():
    """Test that only runs on Python 3.8+"""
    assert True

@pytest.mark.xfail(reason="Known bug in calculation")
def test_known_bug():
    """This test is expected to fail due to known issue"""
    assert 1 / 0 == 0  # This will fail

@pytest.mark.parametrize("input,expected", [
    (2, 4),
    (3, 9),
    (4, 16),
    pytest.param(-1, 1, marks=pytest.mark.xfail(reason="Negative numbers not handled"))
])
def test_square(input, expected):
    """Parameterized test with markers"""
    assert input ** 2 == expected

# Custom markers
@pytest.mark.security
def test_security_validation():
    """Security-related test"""
    assert "password" not in "user_login_data"

@pytest.mark.performance
def test_performance_benchmark():
    """Performance benchmark test"""
    import time
    start_time = time.time()
    # Some operation
    time.sleep(0.1)
    end_time = time.time()
    assert end_time - start_time < 0.5  # Should complete within 0.5 seconds