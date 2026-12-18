# JDBC Flight SQL sidecar (incomplete preview)

This draft sidecar executes Flight SQL statement queries using a separately supplied JDBC driver. Mount driver jars in `/app/drivers`, set `JDBC_URL`, and optionally set `JDBC_USER` and `JDBC_PASSWORD`. `FLIGHT_HOST` defaults to `127.0.0.1`, `FLIGHT_PORT` to `32010`, `ARROW_MEMORY_BYTES` to 268435456 and `FETCH_BATCH_SIZE` to 65536.

Use database credentials that have **only read privileges**, including on callable functions. JDBC read-only mode and SQL parsing are defense in depth; drivers may ignore read-only mode and SELECT expressions can invoke side-effecting functions. Do not expose this unauthenticated plaintext service to an untrusted network. Source errors are redacted.

This is not yet an operational connector: catalog and table metadata endpoints are unimplemented, so Igloo source registration cannot use it. Driver-specific behavior, timeout/cancellation and this Docker image have not been verified. Do not deploy it.
