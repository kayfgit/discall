//! Discord gateway connection and songbird voice wiring.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow};
use songbird::shards::TwilightMap;
use songbird::{Config, CoreEvent, Event, Songbird};
use songbird::driver::{DecodeConfig, DecodeMode};
use tokio::io::{AsyncBufReadExt, BufReader};
use twilight_gateway::{Event as GatewayEvent, EventTypeFlags, Intents, Shard, ShardId, StreamExt};
use twilight_http::Client;
use twilight_model::channel::ChannelType;
use twilight_model::id::Id;
use twilight_model::id::marker::{ChannelMarker, GuildMarker};

use crate::audio;

/// List every voice channel the bot can see, grouped by guild. Uses only the HTTP
/// API — no gateway or voice connection required.
pub async fn list_voice_channels(token: &str) -> Result<()> {
    let http = Client::new(token.to_owned());

    let guilds = http
        .current_user_guilds()
        .await
        .context("failed to request guilds")?
        .model()
        .await?;

    if guilds.is_empty() {
        println!("The bot is not in any servers. Invite it with the Connect + Speak permissions.");
        return Ok(());
    }

    for guild in guilds {
        println!("{} (guild {})", guild.name, guild.id);
        let channels = match http.guild_channels(guild.id).await {
            Ok(resp) => resp.model().await?,
            Err(e) => {
                println!("  <could not list channels: {e}>");
                continue;
            }
        };
        let mut any = false;
        for channel in channels {
            if matches!(channel.kind, ChannelType::GuildVoice | ChannelType::GuildStageVoice) {
                let name = channel.name.as_deref().unwrap_or("<unnamed>");
                println!("  #{name}  (channel {})", channel.id);
                any = true;
            }
        }
        if !any {
            println!("  <no voice channels visible>");
        }
    }
    Ok(())
}

/// Connect to the gateway, join the given voice channel, stream audio both ways, and
/// run an interactive control loop until the user leaves or quits.
pub async fn join_and_run(
    token: String,
    guild_id: u64,
    channel_id: u64,
    input_device: Option<String>,
    output_device: Option<String>,
) -> Result<()> {
    let http = Client::new(token.clone());
    let user_id = http
        .current_user()
        .await
        .context("failed to fetch bot user (is the token valid?)")?
        .model()
        .await?
        .id;

    let intents = Intents::GUILDS | Intents::GUILD_VOICE_STATES;
    let mut shard = Shard::new(ShardId::ONE, token, intents);

    // Songbird needs a way to send gateway commands; hand it this shard's sender.
    let mut senders = HashMap::new();
    senders.insert(0, shard.sender());
    let twilight_map = Arc::new(TwilightMap::new(senders));

    // Decode incoming Opus to PCM (DecodeConfig defaults to 48 kHz stereo).
    let config = Config::default().decode_mode(DecodeMode::Decode(DecodeConfig::default()));
    let songbird = Arc::new(Songbird::twilight_from_config(twilight_map, user_id, config));

    println!("Connecting to Discord...");
    // Drive the gateway until READY, forwarding every event to songbird.
    loop {
        match shard.next_event(EventTypeFlags::all()).await {
            Some(Ok(event)) => {
                songbird.process(&event).await;
                if matches!(event, GatewayEvent::Ready(_)) {
                    break;
                }
            }
            Some(Err(e)) => tracing::warn!("gateway error: {e}"),
            None => return Err(anyhow!("gateway closed before becoming ready")),
        }
    }

    // Keep forwarding gateway events in the background so songbird can complete the
    // voice handshake and react to channel changes.
    let bg_songbird = songbird.clone();
    let gateway_task = tokio::spawn(async move {
        while let Some(item) = shard.next_event(EventTypeFlags::all()).await {
            match item {
                Ok(event) => bg_songbird.process(&event).await,
                Err(e) => tracing::warn!("gateway error: {e}"),
            }
        }
    });

    // Start audio I/O before joining so the mic input exists when we attach it.
    let session = audio::start(input_device, output_device).context("failed to start audio")?;
    let audio::AudioSession {
        mic_input,
        receiver,
        guard: _audio_guard,
    } = session;

    let guild = Id::<GuildMarker>::new(guild_id);
    let channel = Id::<ChannelMarker>::new(channel_id);

    println!("Joining voice channel...");
    let call = songbird
        .join(guild, channel)
        .await
        .context("failed to join voice channel")?;

    {
        let mut call = call.lock().await;
        call.add_global_event(Event::Core(CoreEvent::VoiceTick), receiver);
        call.play_input(mic_input);
    }

    println!("Connected. Commands: [m]ute  [d]eafen  [l]eave/[q]uit  (or Ctrl-C)");

    let mut muted = false;
    let mut deafened = false;
    let mut lines = BufReader::new(tokio::io::stdin()).lines();

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                println!();
                break;
            }
            line = lines.next_line() => {
                match line {
                    Ok(Some(line)) => {
                        match line.trim() {
                            "m" => {
                                muted = !muted;
                                call.lock().await.mute(muted).await?;
                                println!("microphone {}", if muted { "muted" } else { "unmuted" });
                            }
                            "d" => {
                                deafened = !deafened;
                                call.lock().await.deafen(deafened).await?;
                                println!("{}", if deafened { "deafened" } else { "undeafened" });
                            }
                            "l" | "q" => break,
                            "" => {}
                            other => println!("unknown command: {other:?} (m/d/l/q)"),
                        }
                    }
                    Ok(None) => break,
                    Err(e) => {
                        tracing::warn!("stdin error: {e}");
                        break;
                    }
                }
            }
        }
    }

    println!("Disconnecting...");
    songbird.remove(guild).await.ok();
    gateway_task.abort();
    // _audio_guard drops here, stopping the audio thread.
    Ok(())
}
