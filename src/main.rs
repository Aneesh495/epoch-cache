mod replay;
mod service;

use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the cache API and optional trace viewer.
    Serve {
        #[arg(long, default_value = "127.0.0.1:8080")]
        bind: std::net::SocketAddr,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        disk: Option<PathBuf>,
        #[arg(long)]
        credentials: Option<PathBuf>,
        #[arg(long)]
        viewer: Option<PathBuf>,
    },
    /// Compare a policy against a deterministic CSV trace.
    Replay {
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        out: PathBuf,
        #[arg(long)]
        name: String,
        #[arg(long, value_enum, default_value_t = epoch_cache::Policy::CostAware)]
        policy: epoch_cache::Policy,
        #[arg(long, default_value_t = 12_288)]
        bytes_per_tenant: usize,
        #[arg(long, default_value_t = 100_000)]
        slo_ns: u64,
    },
    /// Emit the default configuration as JSON.
    Config,
}

fn main() {
    if let Err(error) = run() {
        eprintln!("epoch-cache: {error}");
        std::process::exit(1);
    }
}

fn run() -> service::ServerResult<()> {
    match Cli::parse().command {
        Command::Serve {
            bind,
            config,
            disk,
            credentials,
            viewer,
        } => tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?
            .block_on(service::serve(
                bind,
                service::load_config(config.as_deref())?,
                disk,
                credentials,
                viewer,
            )),
        Command::Replay {
            input,
            out,
            name,
            policy,
            bytes_per_tenant,
            slo_ns,
        } => replay::run(&input, &out, name, policy, bytes_per_tenant, slo_ns),
        Command::Config => {
            println!(
                "{}",
                serde_json::to_string_pretty(&epoch_cache::Config::default())?
            );
            Ok(())
        }
    }
}
