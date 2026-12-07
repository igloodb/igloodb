pub async fn adbc_postgres_query_example(uri: &str, sql: &str) -> crate::errors::Result<()> {
    igloo_adbc::adbc_postgres::adbc_postgres_query_example(uri, sql)
        .await
        .map_err(|error| match error {
            igloo_adbc::adbc_postgres::AdbcDemoError::Driver(error) => {
                crate::errors::IglooError::AdbcCore(error)
            }
            igloo_adbc::adbc_postgres::AdbcDemoError::Arrow(error) => {
                crate::errors::IglooError::Arrow(error)
            }
        })
}
