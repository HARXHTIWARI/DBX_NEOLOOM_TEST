import pytest

# AC1
def test_import_utility_module():
    from src.utils import utility
    assert utility is not None
