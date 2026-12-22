#![allow(
    clippy::cast_precision_loss,
    clippy::implicit_hasher,
    clippy::missing_errors_doc,
    clippy::missing_panics_doc,
    clippy::must_use_candidate,
    clippy::needless_raw_string_hashes,
    clippy::too_many_lines
)]

mod cli;
mod config;
mod daemon;
mod dirs;
mod identity;
mod login;
mod rebuild;
mod roles;
mod server;
mod telemetry;
mod turns;

use std::process::ExitCode;

use anyhow::Result;

use crate::cli::{Cli, Command, Parsed};
use crate::config::Config;
use crate::dirs::DataDirs;

const EXIT_USAGE: u8 = 2;

#[tokio::main]
async fn main() -> ExitCode {
    let cli = match cli::parse(std::env::args_os()) {
        Ok(Parsed::Run(cli)) => cli,
        Ok(Parsed::Help) => {
            println!("{}", cli::USAGE);
            return ExitCode::SUCCESS;
        }
        Err(message) => {
            eprintln!("arcd: {message}\n\n{}", cli::USAGE);
            return ExitCode::from(EXIT_USAGE);
        }
    };

    match dispatch(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("arcd: {err:?}");
            ExitCode::FAILURE
        }
    }
}

async fn dispatch(cli: Cli) -> Result<()> {
    let config = Config::load(&cli.config)?;

    let dirs = DataDirs::new(&config.data_dir);

    if cli.command != Command::Models {
        telemetry::init(dirs.traces())?;
    }

    match cli.command {
        Command::Models => {
            let menus = roles::menus(
                &config,
                &arc_core::secrets::Secrets::new(dirs.secrets()),
                None,
            )
            .await?;
            for (slug, runner) in &menus[&arc_proto::v1::SessionRole::Chat] {
                println!(
                    "{slug} {} {:?}",
                    runner.context_window.unwrap_or_default(),
                    runner.provider.supported_efforts(slug)
                );
            }
            Ok(())
        }
        Command::Run => daemon::run(config, dirs).await,
        Command::Rebuild => rebuild::run(&dirs),
        Command::Login => login::codex(&config, &dirs).await,
    }
}
