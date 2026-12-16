# Igloo Python client

Install the package from this directory with `pip install .`. The client uses Polars and ADBC Flight SQL and does not require pandas or PyArrow.

```python
from igloo_client import IglooClient

client = IglooClient("flightsql://127.0.0.1:50051?transport=tcp")
frame = client.fetch_time_series("SELECT * FROM events")
```

The default URI targets a local plaintext server at port 50051. Supply a Flight SQL URI configured for your server; omit `transport=tcp` when TLS is required. SQL is passed directly to the server.

Install test dependencies with `pip install '.[test]'` and run `python -m pytest`. The live test starts `target/debug/igloo` if it exists. Build the server before running the live test. It uses an ephemeral loopback port and stops its server afterward.
