#[tokio::main]
async fn main() -> igloo_query::errors::Result<()> {
    igloo_cli::run().await
}
