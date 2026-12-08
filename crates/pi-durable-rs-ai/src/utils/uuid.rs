//! The generator state (the last timestamp and the sequence) lives in a `UuidV7Generator`, which also takes its clock
//! and randomness. `uuidv7` uses one process-wide generator with `pi_durable_rs_js::globals` as its clock and randomness, which
//! `reset_uuidv7` replaces with a fresh one for a test runner that starts a run as a new process would; tests build
//! their own generator. The errors are `UuidV7Error`s.

use std::sync::LazyLock;

use parking_lot::Mutex;

const MAX_UUID_V7_TIMESTAMP: u64 = 0xffffffffffff;
const MAX_SEQUENCE: u64 = (1 << 41) - 1;

/// The `RangeError`s `uuidv7` throws.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum UuidV7Error {
    #[error("UUIDv7 timestamp must be an integer between 0 and {MAX_UUID_V7_TIMESTAMP}")]
    InvalidTimestamp,
    #[error("UUIDv7 generator sequence exhausted")]
    SequenceExhausted,
}

/// `Date.now()`.
pub type Clock = Box<dyn Fn() -> f64 + Send>;
/// `crypto.getRandomValues(bytes)`.
pub type RandomSource = Box<dyn FnMut(&mut [u8]) + Send>;

/// The state of the UUIDv7 generator.
pub struct UuidV7Generator {
    last_ordinary_timestamp: f64,
    sequence: Option<u64>,
    now: Clock,
    fill_random: RandomSource,
}

impl Default for UuidV7Generator {
    fn default() -> Self {
        Self::with_sources(
            Box::new(pi_durable_rs_js::globals::date_now),
            Box::new(pi_durable_rs_js::globals::get_random_values),
        )
    }
}

impl UuidV7Generator {
    /// A generator with the system clock and the OS's randomness.
    pub fn new() -> Self {
        Self::default()
    }

    /// A generator with the given clock and randomness.
    pub fn with_sources(now: Clock, fill_random: RandomSource) -> Self {
        Self {
            last_ordinary_timestamp: -1.0,
            sequence: None,
            now,
            fill_random,
        }
    }

    /// Generate a time-ordered UUIDv7. A supplied timestamp is preserved for follower ids.
    pub fn uuidv7(&mut self, timestamp_ms: Option<f64>) -> Result<String, UuidV7Error> {
        let requested_timestamp = timestamp_ms.unwrap_or_else(|| (self.now)());
        if !(requested_timestamp.is_finite()
            && requested_timestamp.fract() == 0.0
            && requested_timestamp >= 0.0
            && requested_timestamp <= MAX_UUID_V7_TIMESTAMP as f64)
        {
            return Err(UuidV7Error::InvalidTimestamp);
        }

        let effective_timestamp = match timestamp_ms {
            None => requested_timestamp.max(self.last_ordinary_timestamp),
            Some(timestamp_ms) => timestamp_ms,
        };
        if timestamp_ms.is_none() {
            self.last_ordinary_timestamp = effective_timestamp;
        }

        let mut random = [0u8; 16];
        (self.fill_random)(&mut random);
        let sequence = match self.sequence {
            None => u64::from_be_bytes([
                0, 0, 0, random[1], random[2], random[3], random[4], random[5],
            ]),
            Some(sequence) => {
                if sequence == MAX_SEQUENCE {
                    return Err(UuidV7Error::SequenceExhausted);
                }
                sequence + 1
            }
        };
        self.sequence = Some(sequence);

        // The 41-bit sequence fills the bits after the timestamp, the version and the variant, from its high 4, 8, 6,
        // 8, 8 and 7 bits, and the bits after it are random. The builder writes the version and variant over the
        // high bits of the first and third byte.
        let counter_random_bytes = [
            (sequence >> 37) as u8,
            (sequence >> 29) as u8,
            (sequence >> 23) as u8,
            (sequence >> 15) as u8,
            (sequence >> 7) as u8,
            ((sequence & 0x7f) << 1) as u8 | (random[11] & 0x01),
            random[12],
            random[13],
            random[14],
            random[15],
        ];
        let uuid = uuid::Builder::from_unix_timestamp_millis(
            effective_timestamp as u64,
            &counter_random_bytes,
        )
        .into_uuid();
        Ok(uuid.to_string())
    }
}

static GENERATOR: LazyLock<Mutex<UuidV7Generator>> =
    LazyLock::new(|| Mutex::new(UuidV7Generator::new()));

/// Generate a time-ordered UUIDv7. A supplied timestamp is preserved for follower ids.
pub fn uuidv7(timestamp_ms: Option<f64>) -> Result<String, UuidV7Error> {
    GENERATOR.lock().uuidv7(timestamp_ms)
}

/// Replace the process-wide generator with a fresh one, as a new process starts with: no last timestamp, no sequence.
pub fn reset_uuidv7() {
    *GENERATOR.lock() = UuidV7Generator::new();
}
