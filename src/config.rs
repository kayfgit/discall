//! Bot token resolution.

use anyhow::{Result, bail};

/// Resolve the Discord bot token, preferring an explicit `--token` flag, then the
/// `DISCORD_TOKEN` environment variable.
pub fn resolve_token(cli_token: Option<String>) -> Result<String> {
    if let Some(token) = cli_token.filter(|t| !t.trim().is_empty()) {
        return Ok(token);
    }
    if let Ok(token) = std::env::var("DISCORD_TOKEN") {
        if !token.trim().is_empty() {
            return Ok(token);
        }
    }
    bail!("no bot token found: pass --token <TOKEN> or set the DISCORD_TOKEN environment variable");
}
