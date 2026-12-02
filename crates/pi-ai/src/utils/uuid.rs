//! Port of packages/ai/src/utils/uuid.ts at upstream 0b251093e.
//!
//! Deviations: the module state (`lastOrdinaryTimestamp`, `sequence`) lives in a `UuidV7Generator`, which also takes
//! its clock (`Date.now`) and randomness (`crypto.getRandomValues`). `uuidv7` uses one process-wide generator with
//! `pi_js::globals` as its clock and randomness, which `reset_uuidv7` replaces with a fresh one for a test runner that
//! starts a run as a new process would; tests build their own generator where upstream fakes timers and stubs
//! `crypto`. The `RangeError`s are `UuidV7Error`s with the same messages.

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
            Box::new(pi_js::globals::date_now),
            Box::new(pi_js::globals::get_random_values),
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

        let mut bytes = [0u8; 16];
        (self.fill_random)(&mut bytes);
        let sequence = match self.sequence {
            None => {
                (u64::from(bytes[1]) << 32)
                    | (u64::from(bytes[2]) << 24)
                    | (u64::from(bytes[3]) << 16)
                    | (u64::from(bytes[4]) << 8)
                    | u64::from(bytes[5])
            }
            Some(sequence) => {
                if sequence == MAX_SEQUENCE {
                    return Err(UuidV7Error::SequenceExhausted);
                }
                sequence + 1
            }
        };
        self.sequence = Some(sequence);

        let timestamp = effective_timestamp as u64;
        for index in (0..=5).rev() {
            bytes[index] = ((timestamp >> ((5 - index) * 8)) & 0xff) as u8;
        }
        bytes[6] = 0x70 | ((sequence >> 37) & 0x0f) as u8;
        bytes[7] = ((sequence >> 29) & 0xff) as u8;
        bytes[8] = 0x80 | ((sequence >> 23) & 0x3f) as u8;
        bytes[9] = ((sequence >> 15) & 0xff) as u8;
        bytes[10] = ((sequence >> 7) & 0xff) as u8;
        bytes[11] = (((sequence & 0x7f) << 1) as u8) | (bytes[11] & 0x01);

        let hex: Vec<String> = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        Ok(format!(
            "{}-{}-{}-{}-{}",
            hex[0..4].concat(),
            hex[4..6].concat(),
            hex[6..8].concat(),
            hex[8..10].concat(),
            hex[10..].concat()
        ))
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
