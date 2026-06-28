//! discall — a lightweight CLI for Discord voice channels.

mod audio;
mod config;
mod discord;
mod resample;

use anyhow::Result;
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "discall", about = "Lightweight CLI for Discord voice channels", version)]
struct Cli {
    /// Bot token (overrides the DISCORD_TOKEN environment variable).
    #[arg(long, global = true)]
    token: Option<String>,

    /// Enable verbose (debug) logging.
    #[arg(long, global = true)]
    verbose: bool,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// List available audio input and output devices.
    Devices,
    /// List the bot's servers and their voice channels (with IDs).
    List,
    /// Join a voice channel and stream audio until you quit.
    Join {
        /// Guild (server) ID.
        guild_id: u64,
        /// Voice channel ID.
        channel_id: u64,
        /// Input (microphone) device name; defaults to the system default.
        #[arg(long)]
        input_device: Option<String>,
        /// Output (speaker) device name; defaults to the system default.
        #[arg(long)]
        output_device: Option<String>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    let level = if cli.verbose {
        tracing::Level::DEBUG
    } else {
        tracing::Level::WARN
    };
    tracing_subscriber::fmt().with_max_level(level).init();

    match cli.command {
        Command::Devices => audio::list_devices(),
        Command::List => {
            let token = config::resolve_token(cli.token)?;
            discord::list_voice_channels(&token).await
        }
        Command::Join {
            guild_id,
            channel_id,
            input_device,
            output_device,
        } => {
            let token = config::resolve_token(cli.token)?;
            discord::join_and_run(token, guild_id, channel_id, input_device, output_device).await
        }
    }
}
