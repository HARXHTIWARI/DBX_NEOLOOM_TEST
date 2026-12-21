import pytest
from unittest.mock import MagicMock, patch

from src.payments_etl.entry import main


# AC6
def test_main_orchestrates_transform_and_merge():
    # Arrange
    mock_spark = MagicMock()
    mock_clean_df = MagicMock()
    
    # Patch the dependencies as looked up by entry.py
    with patch("src.payments_etl.entry.filter_and_deduplicate") as mock_filter_dedup, \
         patch("src.payments_etl.entry.merge_payments") as mock_merge:

        # Simulate transform output
        mock_filter_dedup.return_value = mock_clean_df

        # Act
        main(mock_spark)

        # Assert
        mock_spark.table.assert_called_once_with("dev_bronze_lakehouse.claims_denial_schema.lb_payments_history")
        mock_filter_dedup.assert_called_once_with(mock_spark.table.return_value)
        mock_merge.assert_called_once_with(mock_clean_df, "dev_silver_lakehouse.sdlc_poc.payments_curated")