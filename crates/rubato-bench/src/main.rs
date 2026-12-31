use clap::Parser;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    rubato_bench::run(rubato_bench::Cli::parse()).await?;
    Ok(())
}
