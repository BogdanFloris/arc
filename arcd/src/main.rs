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

use crate::cli::Command;
use crate::dirs::DataDirs;

const EXIT_USAGE: u8 = 2;

#[tokio::main]
async fn main() -> ExitCode {
    let command = match cli::parse(std::env::args_os().skip(1)) {
        Ok(command) => command,
        Err(message) => {
            eprintln!("arcd: {message}\n\n{}", cli::USAGE);
            return ExitCode::from(EXIT_USAGE);
        }
    };

    match dispatch(command).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("arcd: {err:?}");
            ExitCode::FAILURE
        }
    }
}

async fn dispatch(command: Command) -> Result<()> {
    if command == Command::Help {
        println!("{}", cli::USAGE);
        return Ok(());
    }
    let dirs = DataDirs::from_env()?;
    if command == Command::Models {
        let secrets = arc_core::secrets::Secrets::new(dirs.secrets());
        for (slug, runner) in roles::catalog(&secrets, None).await? {
            println!(
                "{slug} {} {:?}",
                runner.context_window.unwrap_or_default(),
                runner.provider.supported_efforts(&slug)
            );
        }
        return Ok(());
    }
    telemetry::init(dirs.traces())?;
    match command {
        Command::Run => daemon::run(dirs).await,
        Command::Rebuild => rebuild::run(&dirs),
        Command::Login => login::codex(&dirs).await,
        Command::Help | Command::Models => unreachable!(),
    }
}
