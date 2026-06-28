//! Cross-platform audio I/O via cpal, bridged to songbird through ring buffers.
//!
//! cpal streams are not `Send` on all platforms, so both the input and output
//! streams live on a dedicated thread. The thread hands the `Send` ends of the ring
//! buffers (and the chosen output rate) back to the caller, then parks until asked
//! to shut down. Resampling between the device rate and Discord's 48 kHz happens at
//! the producer side of each ring (see [`crate::resample`]).

mod sink;
mod source;

pub use sink::VoiceReceiver;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use cpal::{Device, FromSample, Host, Sample, SampleFormat, SizedSample, Stream};
use ringbuf::traits::{Consumer, Producer, Split};
use ringbuf::{HeapCons, HeapProd, HeapRb};
use songbird::input::{Input, RawAdapter};

use source::MicSource;

/// Discord voice runs at 48 kHz stereo, always.
pub const SAMPLE_RATE: u32 = 48_000;
pub const CHANNELS: usize = 2;

/// A live audio session: a microphone input for songbird, a voice-receive handler,
/// and a guard that tears down the audio thread when dropped.
pub struct AudioSession {
    pub mic_input: Input,
    pub receiver: VoiceReceiver,
    pub guard: AudioGuard,
}

/// Keeps the audio thread alive; stops it on drop.
pub struct AudioGuard {
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl Drop for AudioGuard {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// The `Send` ends handed back from the audio thread once streams are running.
type SetupPieces = (HeapCons<f32>, HeapProd<f32>, u32);

/// Start audio capture and playback, returning a ready-to-use session.
pub fn start(input_device: Option<String>, output_device: Option<String>) -> Result<AudioSession> {
    let shutdown = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::channel::<Result<SetupPieces>>();

    let thread_shutdown = shutdown.clone();
    let handle = std::thread::Builder::new()
        .name("discall-audio".into())
        .spawn(move || run_audio_thread(input_device, output_device, thread_shutdown, tx))
        .context("failed to spawn audio thread")?;

    let (mic_cons, spk_prod, out_rate) = rx
        .recv()
        .context("audio thread exited before initialising")??;

    let mic_input =
        Input::from(RawAdapter::new(MicSource::new(mic_cons), SAMPLE_RATE, CHANNELS as u32));
    let receiver = VoiceReceiver::new(spk_prod, out_rate);

    Ok(AudioSession {
        mic_input,
        receiver,
        guard: AudioGuard {
            shutdown,
            handle: Some(handle),
        },
    })
}

/// Best-effort display name for a device.
fn device_name(device: &Device) -> Option<String> {
    device.description().ok().map(|d| d.name().to_owned())
}

/// Print available input and output devices.
pub fn list_devices() -> Result<()> {
    let host = cpal::default_host();

    let default_in = host.default_input_device().and_then(|d| device_name(&d));
    println!("Input devices:");
    if let Ok(devices) = host.input_devices() {
        for device in devices {
            if let Some(name) = device_name(&device) {
                let marker = if Some(&name) == default_in.as_ref() {
                    " (default)"
                } else {
                    ""
                };
                println!("  {name}{marker}");
            }
        }
    }

    let default_out = host.default_output_device().and_then(|d| device_name(&d));
    println!("Output devices:");
    if let Ok(devices) = host.output_devices() {
        for device in devices {
            if let Some(name) = device_name(&device) {
                let marker = if Some(&name) == default_out.as_ref() {
                    " (default)"
                } else {
                    ""
                };
                println!("  {name}{marker}");
            }
        }
    }

    Ok(())
}

fn run_audio_thread(
    input_device: Option<String>,
    output_device: Option<String>,
    shutdown: Arc<AtomicBool>,
    tx: mpsc::Sender<Result<SetupPieces>>,
) {
    match build_streams(input_device, output_device) {
        Ok((in_stream, out_stream, mic_cons, spk_prod, out_rate)) => {
            if tx.send(Ok((mic_cons, spk_prod, out_rate))).is_err() {
                return;
            }
            // Hold the streams alive until asked to stop.
            while !shutdown.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(100));
            }
            drop(in_stream);
            drop(out_stream);
        }
        Err(e) => {
            let _ = tx.send(Err(e));
        }
    }
}

fn build_streams(
    input_device: Option<String>,
    output_device: Option<String>,
) -> Result<(Stream, Stream, HeapCons<f32>, HeapProd<f32>, u32)> {
    let host = cpal::default_host();

    let in_dev = select_device(&host, input_device.as_deref(), true)?;
    let out_dev = select_device(&host, output_device.as_deref(), false)?;

    let in_cfg = in_dev
        .default_input_config()
        .context("no default input config")?;
    let out_cfg = out_dev
        .default_output_config()
        .context("no default output config")?;

    let in_rate = in_cfg.sample_rate();
    let in_channels = in_cfg.channels();
    let out_rate = out_cfg.sample_rate();
    let out_channels = out_cfg.channels();

    tracing::info!(
        "input: {} Hz x{} ({:?}); output: {} Hz x{} ({:?})",
        in_rate,
        in_channels,
        in_cfg.sample_format(),
        out_rate,
        out_channels,
        out_cfg.sample_format(),
    );

    // Mic ring carries 48 kHz stereo (post-resample); ~1 s of slack.
    let (mic_prod, mic_cons) = HeapRb::<f32>::new(SAMPLE_RATE as usize * CHANNELS).split();
    // Speaker ring carries device-rate stereo (pre-output); ~1 s of slack.
    let (spk_prod, spk_cons) = HeapRb::<f32>::new(out_rate as usize * CHANNELS).split();

    let in_stream = {
        let cfg = in_cfg.config();
        match in_cfg.sample_format() {
            SampleFormat::F32 => build_input::<f32>(&in_dev, &cfg, in_channels, in_rate, mic_prod)?,
            SampleFormat::I16 => build_input::<i16>(&in_dev, &cfg, in_channels, in_rate, mic_prod)?,
            SampleFormat::U16 => build_input::<u16>(&in_dev, &cfg, in_channels, in_rate, mic_prod)?,
            other => bail!("unsupported input sample format: {other:?}"),
        }
    };

    let out_stream = {
        let cfg = out_cfg.config();
        match out_cfg.sample_format() {
            SampleFormat::F32 => build_output::<f32>(&out_dev, &cfg, out_channels, spk_cons)?,
            SampleFormat::I16 => build_output::<i16>(&out_dev, &cfg, out_channels, spk_cons)?,
            SampleFormat::U16 => build_output::<u16>(&out_dev, &cfg, out_channels, spk_cons)?,
            other => bail!("unsupported output sample format: {other:?}"),
        }
    };

    in_stream.play().context("failed to start input stream")?;
    out_stream.play().context("failed to start output stream")?;

    Ok((in_stream, out_stream, mic_cons, spk_prod, out_rate))
}

fn select_device(host: &Host, name: Option<&str>, input: bool) -> Result<Device> {
    match name {
        Some(name) => {
            let mut devices = if input {
                host.input_devices()?
            } else {
                host.output_devices()?
            };
            devices
                .find(|d| device_name(d).as_deref() == Some(name))
                .ok_or_else(|| anyhow!("audio device '{name}' not found"))
        }
        None => if input {
            host.default_input_device()
        } else {
            host.default_output_device()
        }
        .ok_or_else(|| anyhow!("no default {} device", if input { "input" } else { "output" })),
    }
}

/// Build an input stream that converts device samples to 48 kHz stereo `f32` and
/// pushes them into the mic ring buffer.
fn build_input<T>(
    device: &Device,
    config: &cpal::StreamConfig,
    channels: u16,
    in_rate: u32,
    mut prod: HeapProd<f32>,
) -> Result<Stream>
where
    T: SizedSample,
    f32: FromSample<T>,
{
    let channels = channels as usize;
    let mut resampler = Resampler::new(in_rate, SAMPLE_RATE);
    let mut frames: Vec<[f32; 2]> = Vec::new();
    let mut out: Vec<[f32; 2]> = Vec::new();

    let stream = device.build_input_stream::<T, _, _>(
        config.clone(),
        move |data: &[T], _| {
            frames.clear();
            let mut i = 0;
            while i + channels <= data.len() {
                let l = f32::from_sample(data[i]);
                let r = if channels >= 2 {
                    f32::from_sample(data[i + 1])
                } else {
                    l
                };
                frames.push([l, r]);
                i += channels;
            }
            out.clear();
            resampler.process(&frames, &mut out);
            for frame in &out {
                let _ = prod.try_push(frame[0]);
                let _ = prod.try_push(frame[1]);
            }
        },
        |e| tracing::error!("input stream error: {e}"),
        None,
    )?;
    Ok(stream)
}

/// Build an output stream that drains device-rate stereo `f32` from the speaker ring
/// buffer, emitting silence on underrun.
fn build_output<T>(
    device: &Device,
    config: &cpal::StreamConfig,
    channels: u16,
    mut cons: HeapCons<f32>,
) -> Result<Stream>
where
    T: SizedSample + FromSample<f32>,
{
    let channels = channels as usize;

    let stream = device.build_output_stream::<T, _, _>(
        config.clone(),
        move |data: &mut [T], _| {
            let mut i = 0;
            while i + channels <= data.len() {
                let l = cons.try_pop().unwrap_or(0.0);
                let r = cons.try_pop().unwrap_or(0.0);
                if channels == 1 {
                    data[i] = T::from_sample((l + r) * 0.5);
                } else {
                    data[i] = T::from_sample(l);
                    data[i + 1] = T::from_sample(r);
                    for c in 2..channels {
                        data[i + c] = T::from_sample(0.0f32);
                    }
                }
                i += channels;
            }
            for sample in data[i..].iter_mut() {
                *sample = T::from_sample(0.0f32);
            }
        },
        |e| tracing::error!("output stream error: {e}"),
        None,
    )?;
    Ok(stream)
}

use crate::resample::Resampler;
