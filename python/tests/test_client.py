from unittest.mock import patch

import polars as pl

from igloo_client import IglooClient


def test_forwards_query_and_uri():
    frame = pl.DataFrame({"value": [1]})
    with patch("igloo_client.pl.read_database_uri", return_value=frame) as read:
        client = IglooClient("flightsql://example:123?transport=tcp")
        assert client.fetch_time_series("SELECT 1") is frame
    read.assert_called_once_with("SELECT 1", client.uri, engine="adbc")


def test_default_is_local_plaintext():
    assert IglooClient().uri == "flightsql://127.0.0.1:50051?transport=tcp"
