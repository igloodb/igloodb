import os
from pathlib import Path
import queue
import re
import subprocess
import threading
from datetime import datetime

import adbc_driver_flightsql.dbapi as dbapi
import polars as pl
import pytest

from igloo_client import IglooClient


@pytest.fixture
def flight_uri():
    binary = Path(__file__).resolve().parents[2] / "target" / "debug" / "igloo"
    if not binary.is_file():
        pytest.skip("Build target/debug/igloo to run the live test")
    env = os.environ.copy()
    env["IGLOO_FLIGHT_SQL_ADDR"] = "127.0.0.1:0"
    env["RUST_LOG"] = "info"
    proc = subprocess.Popen(
        [str(binary), "serve-flight"], env=env, stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, text=True,
    )
    lines = queue.Queue()

    def collect():
        for line in proc.stdout:
            lines.put(line)

    threading.Thread(target=collect, daemon=True).start()
    try:
        for _ in range(100):
            try:
                line = lines.get(timeout=0.2)
            except queue.Empty:
                if proc.poll() is not None:
                    pytest.fail(f"Flight server exited with {proc.returncode}")
                continue
            match = re.search(r"Flight SQL server listening on (127\.0\.0\.1:\d+)", line)
            if match:
                yield f"flightsql://{match.group(1)}?transport=tcp"
                return
        pytest.fail("Flight server did not report its address")
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        proc.stdout.close()


def test_ingest_and_query_time_buckets(flight_uri):
    data = pl.DataFrame({
        "ts": [datetime(2024, 1, 1, 0, 0, 10), datetime(2024, 1, 1, 0, 0, 40),
               datetime(2024, 1, 1, 0, 1, 5)],
        "value": pl.Series([1, None, 3], dtype=pl.Int64),
    })
    with dbapi.connect(flight_uri, autocommit=True) as conn:
        with conn.cursor() as cursor:
            assert cursor.adbc_ingest("events", data.__arrow_c_stream__()) == 3
    result = IglooClient(flight_uri).fetch_time_series(
        "SELECT time_bucket(INTERVAL '1 minute', ts) AS bucket, "
        "SUM(value) AS total, COUNT(*) AS n FROM events GROUP BY bucket ORDER BY bucket"
    )
    assert result.schema == {"bucket": pl.Datetime("us"), "total": pl.Int64, "n": pl.Int64}
    assert result.to_dict(as_series=False) == {
        "bucket": [datetime(2024, 1, 1), datetime(2024, 1, 1, 0, 1)],
        "total": [1, 3], "n": [2, 1],
    }
    raw = IglooClient(flight_uri).fetch_time_series("SELECT value FROM events ORDER BY ts")
    assert raw.schema == {"value": pl.Int64}
    assert raw["value"].to_list() == [1, None, 3]
