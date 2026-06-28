//! Voice-receive sink: mixes decoded audio from all speakers and feeds the speaker
//! ring buffer.

use std::sync::Mutex;

use async_trait::async_trait;
use ringbuf::HeapProd;
use ringbuf::traits::Producer;
use songbird::events::context_data::VoiceTick;
use songbird::{Event, EventContext, EventHandler};

use crate::resample::Resampler;

/// Songbird event handler for `CoreEvent::VoiceTick`, fired every 20 ms with the
/// decoded audio of every user in the channel. It sums all speakers, resamples to
/// the output device rate, and pushes the result into the speaker ring buffer.
pub struct VoiceReceiver {
    inner: Mutex<Inner>,
}

struct Inner {
    prod: HeapProd<f32>,
    resampler: Resampler,
    /// Per-tick accumulator for summing speakers (interleaved i32 to avoid clipping
    /// during the sum).
    acc: Vec<i32>,
    /// Stereo frames built from `acc` before resampling.
    frames: Vec<[f32; 2]>,
    /// Resampled output frames.
    out: Vec<[f32; 2]>,
}

impl VoiceReceiver {
    pub fn new(prod: HeapProd<f32>, out_rate: u32) -> Self {
        Self {
            inner: Mutex::new(Inner {
                prod,
                resampler: Resampler::new(super::SAMPLE_RATE, out_rate),
                acc: Vec::new(),
                frames: Vec::new(),
                out: Vec::new(),
            }),
        }
    }
}

#[async_trait]
impl EventHandler for VoiceReceiver {
    async fn act(&self, ctx: &EventContext<'_>) -> Option<Event> {
        if let EventContext::VoiceTick(tick) = ctx {
            if let Ok(mut guard) = self.inner.lock() {
                mix_tick(&mut guard, tick);
            }
        }
        None
    }
}

/// Sum every speaker's decoded PCM, resample, and enqueue for playback.
fn mix_tick(inner: &mut Inner, tick: &VoiceTick) {
    // Decoded voice is interleaved 16-bit stereo PCM at 48 kHz (native endianness),
    // ~20 ms per tick. Speakers may differ slightly in length; mix up to the longest.
    let max_len = tick
        .speaking
        .values()
        .filter_map(|v| v.decoded_voice.as_ref().map(|a| a.len()))
        .max()
        .unwrap_or(0);
    if max_len == 0 {
        return;
    }

    inner.acc.clear();
    inner.acc.resize(max_len, 0);
    for data in tick.speaking.values() {
        if let Some(audio) = &data.decoded_voice {
            for (slot, &sample) in inner.acc.iter_mut().zip(audio.iter()) {
                *slot += sample as i32;
            }
        }
    }

    inner.frames.clear();
    let mut i = 0;
    while i + 1 < inner.acc.len() {
        let l = inner.acc[i].clamp(-32768, 32767) as f32 / 32768.0;
        let r = inner.acc[i + 1].clamp(-32768, 32767) as f32 / 32768.0;
        inner.frames.push([l, r]);
        i += 2;
    }

    inner.out.clear();
    inner.resampler.process(&inner.frames, &mut inner.out);

    for frame in &inner.out {
        // Drop samples on overrun rather than block the event thread.
        let _ = inner.prod.try_push(frame[0]);
        let _ = inner.prod.try_push(frame[1]);
    }
}
