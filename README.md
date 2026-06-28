# discall

A lightweight CLI for talking and listening in Discord **server voice channels** —
no Electron, no text chat, no GIFs, no profiles. Just connect, speak, and listen.

It uses a **bot account** (ToS-compliant) and joins server voice channels. DM/group
calls are intentionally not supported (Discord bots cannot place them).

## How it works

- [`songbird`](https://crates.io/crates/songbird) handles the Discord voice protocol
  (voice gateway, UDP/RTP, Opus, and the current `aead_*` encryption modes).
- [`twilight`](https://twilight.rs) provides a lean gateway + HTTP client.
- [`cpal`](https://crates.io/crates/cpal) captures the microphone and plays audio,
  bridged to songbird through lock-free ring buffers. A tiny in-house linear
  resampler converts between the device rate and Discord's 48 kHz.

## Prerequisites

The Opus codec is built from C source, so building needs:

- The Rust **windows-gnu** toolchain: `rustup toolchain install stable-x86_64-pc-windows-gnu`.
  This directory has a rustup override set to it (`rustup override set stable-x86_64-pc-windows-gnu`).
- A GCC toolchain, `cmake`, and `ninja` on `PATH`. With scoop:
  `scoop install gcc cmake ninja`.

`.cargo/config.toml` forces the cmake **Ninja** generator, which is required for the
Opus build to succeed under the gnu toolchain.

## Build

```sh
cargo build --release
# binary at target/release/discall.exe
```

## Setup: create a bot

1. Create an application + bot at <https://discord.com/developers/applications> and
   copy the **bot token**.
2. Invite the bot to your server with the **Connect** and **Speak** permissions.
3. Provide the token via the `DISCORD_TOKEN` environment variable or `--token`:
   - PowerShell: `$env:DISCORD_TOKEN = "your-token"`

## Usage

```sh
# List your audio devices
discall devices

# List the bot's servers and their voice channels (with IDs)
discall list

# Join a voice channel and stream audio until you quit
discall join <GUILD_ID> <CHANNEL_ID>

# Optionally pick non-default audio devices
discall join <GUILD_ID> <CHANNEL_ID> --input-device "<name>" --output-device "<name>"
```

While connected, type a command and press Enter:

| Key | Action       |
|-----|--------------|
| `m` | toggle mute  |
| `d` | toggle deafen|
| `l` | leave        |
| `q` | quit         |

`Ctrl-C` also disconnects cleanly.
