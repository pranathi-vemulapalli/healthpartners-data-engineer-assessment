
"""Test how the pipeline handles a failed download."""

from unittest.mock import patch
import requests
import main


def fake_download(*args, **kwargs):
    """Simulate a network failure."""
    raise requests.exceptions.ConnectionError(
        "Simulated network failure"
    )


def test_failed_download():
    """Verify failed datasets are not recorded as successful."""
    sample = {
        "identifier": "test-failure-001",
        "title": "Test Hospital Dataset",
        "modified": "2026-12-26",
        "distribution": [
            {
                "mediaType": "text/csv",
                "downloadURL": "https://example.com/test.csv"
            }
        ]
    }

    metadata = {}

    with patch("main.requests.get", side_effect=fake_download):
        completed, failed = main.download_parallel(
            [sample], metadata
        )

    assert completed == 0
    assert failed == 1
    assert "test-failure-001" not in metadata

    print("PASS: Failed downloads are not recorded as successful.")


if __name__ == "__main__":
    test_failed_download()
