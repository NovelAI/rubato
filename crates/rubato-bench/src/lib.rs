//! rubato-bench: an OTLP load generator and a Tempo HTTP API query suite.
//!
//! It works against any server that accepts OTLP and answers Tempo's HTTP API, so the
//! same run can be repeated against Tempo and rubato and compared.

pub mod client;
pub mod loadgen;
pub mod manifest;
pub mod query;
pub mod report;
pub mod workload;

use anyhow::Result;
use clap::{Parser, Subcommand};

#[derive(Parser, Debug)]
#[command(name = "rubato-bench", about = "Load generator and query suite for Tempo-compatible trace stores")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand, Debug)]
pub enum Command {
    /// Send synthetic OTLP traffic and record what was sent in a manifest.
    Gen(loadgen::GenArgs),
    /// Run the query suite against a Tempo HTTP API and check results against a manifest.
    Query(query::QueryArgs),
    /// Print a side-by-side table of several query results files.
    Compare(report::CompareArgs),
}

/// Runs one command. Returns the JSON summary of `gen` and `query`, or the table of `compare`.
pub async fn run(cli: Cli) -> Result<serde_json::Value> {
    match cli.command {
        Command::Gen(a) => loadgen::run(a).await,
        Command::Query(a) => query::run(a).await,
        Command::Compare(a) => {
            let table = report::compare(a)?;
            println!("{table}");
            Ok(serde_json::Value::String(table))
        }
    }
}
