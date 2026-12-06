"""Read Igloo Flight SQL results directly into Polars."""

import polars as pl

__all__ = ["IglooClient"]


class IglooClient:
    """A lightweight client for a Flight SQL URI."""

    def __init__(self, uri: str = "flightsql://127.0.0.1:50051?transport=tcp") -> None:
        self.uri = uri

    def fetch_time_series(self, query: str) -> pl.DataFrame:
        """Execute SQL and return its result as a Polars DataFrame."""
        return pl.read_database_uri(query, self.uri, engine="adbc")
