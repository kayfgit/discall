//! Microphone source: bridges captured PCM into songbird as a live input.

use std::io::{self, Read, Seek, SeekFrom};
use std::sync::Mutex;

use ringbuf::HeapCons;
use ringbuf::traits::Consumer;
use songbird::input::core::io::MediaSource;

/// A never-ending [`MediaSource`] of interleaved little-endian `f32` PCM at 48 kHz
/// stereo, fed from the capture ring buffer.
///
/// Crucially this **never returns EOF**: when the ring buffer is empty it emits
/// silence instead. A normal reader hitting EOF would cause songbird to end the
/// track, so the mic would stop streaming after the first underrun (songbird issue
/// #260). Returning silence keeps the live mic input alive indefinitely.
///
/// The consumer is wrapped in a `Mutex` purely so the struct is `Sync` (required by
/// `MediaSource`); only songbird's mixer thread ever reads from it, so the lock is
/// uncontended.
pub struct MicSource {
    cons: Mutex<HeapCons<f32>>,
}

impl MicSource {
    pub fn new(cons: HeapCons<f32>) -> Self {
        Self {
            cons: Mutex::new(cons),
        }
    }
}

impl Read for MicSource {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        // Each sample is a 4-byte little-endian f32.
        let sample_count = buf.len() / 4;
        if sample_count == 0 {
            return Ok(0);
        }
        let mut cons = self.cons.lock().expect("mic consumer lock poisoned");
        for i in 0..sample_count {
            let sample = cons.try_pop().unwrap_or(0.0);
            buf[i * 4..i * 4 + 4].copy_from_slice(&sample.to_le_bytes());
        }
        Ok(sample_count * 4)
    }
}

impl Seek for MicSource {
    fn seek(&mut self, _pos: SeekFrom) -> io::Result<u64> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "microphone stream is not seekable",
        ))
    }
}

impl MediaSource for MicSource {
    fn is_seekable(&self) -> bool {
        false
    }

    fn byte_len(&self) -> Option<u64> {
        None
    }
}
