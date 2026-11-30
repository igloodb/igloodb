#[tokio::main]
async fn main() -> igloo_core::errors::Result<()> {
    igloo_cli::run().await
}
