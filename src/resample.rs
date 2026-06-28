//! Tiny push-based linear resampler for interleaved stereo `f32` audio.
//!
//! Discord voice is always 48 kHz stereo, but audio devices run at whatever rate
//! they like. We resample at the producer side of each ring buffer: the mic
//! callback converts device-rate -> 48 kHz, and the voice-receive handler converts
//! 48 kHz -> device-rate. Linear interpolation is more than adequate for speech and
//! keeps the dependency footprint (and binary) small.

/// Stateful linear resampler over stereo frames (`[left, right]`).
///
/// Push-based and stateful across calls, so block boundaries are seamless.
pub struct Resampler {
    /// How far to advance through the input per emitted output sample.
    step: f64,
    /// Fractional position within the current input interval, in `[0, 1)`.
    t: f64,
    /// Previous input frame (the start of the current interpolation interval).
    prev: [f32; 2],
    /// Whether we have consumed at least one input frame yet.
    primed: bool,
}

impl Resampler {
    pub fn new(in_rate: u32, out_rate: u32) -> Self {
        debug_assert!(in_rate > 0 && out_rate > 0);
        Self {
            step: in_rate as f64 / out_rate as f64,
            t: 0.0,
            prev: [0.0, 0.0],
            primed: false,
        }
    }

    /// Resample `input` frames, appending the results to `out`.
    pub fn process(&mut self, input: &[[f32; 2]], out: &mut Vec<[f32; 2]>) {
        for &cur in input {
            if !self.primed {
                self.prev = cur;
                self.primed = true;
                continue;
            }
            // Emit every output sample whose position falls inside [prev, cur).
            while self.t < 1.0 {
                let a = self.t as f32;
                out.push([
                    self.prev[0] + (cur[0] - self.prev[0]) * a,
                    self.prev[1] + (cur[1] - self.prev[1]) * a,
                ]);
                self.t += self.step;
            }
            self.t -= 1.0;
            self.prev = cur;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn count_out(in_rate: u32, out_rate: u32, in_frames: usize) -> usize {
        let mut r = Resampler::new(in_rate, out_rate);
        let input: Vec<[f32; 2]> = (0..in_frames).map(|i| [i as f32, i as f32]).collect();
        let mut out = Vec::new();
        r.process(&input, &mut out);
        out.len()
    }

    #[test]
    fn upsampling_roughly_triples() {
        // 16k -> 48k should yield ~3x the samples (minus the one priming frame).
        let n = count_out(16_000, 48_000, 1_600);
        assert!((4_600..=4_800).contains(&n), "got {n}");
    }

    #[test]
    fn downsampling_roughly_thirds() {
        // 48k -> 16k should yield ~1/3 the samples.
        let n = count_out(48_000, 16_000, 4_800);
        assert!((1_500..=1_700).contains(&n), "got {n}");
    }

    #[test]
    fn identity_passes_through_values() {
        let mut r = Resampler::new(48_000, 48_000);
        let input: Vec<[f32; 2]> = (0..10).map(|i| [i as f32, -(i as f32)]).collect();
        let mut out = Vec::new();
        r.process(&input, &mut out);
        // One frame of priming delay, then values pass through unchanged.
        assert_eq!(out.len(), 9);
        assert_eq!(out[0], [0.0, 0.0]);
        assert_eq!(out[1], [1.0, -1.0]);
    }
}
