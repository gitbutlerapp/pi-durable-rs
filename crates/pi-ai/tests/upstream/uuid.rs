//! Port of packages/ai/test/uuid.test.ts at upstream 0b251093e.
//!
//! Upstream fakes `Date.now` with vitest's timers and stubs `crypto.getRandomValues`; these tests give a
//! `UuidV7Generator` the clock and the randomness instead.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

use pi_ai::utils::uuid::{UuidV7Error, UuidV7Generator, uuidv7};
use regex::Regex;

const UUID_V7_RE: &str = r"^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$";
const TIMESTAMP: f64 = 0x0123456789ab_u64 as f64;

fn parse_timestamp(uuid: &str) -> f64 {
    let hex: String = uuid.replace('-', "")[..12].to_owned();
    u64::from_str_radix(&hex, 16).expect("hex timestamp") as f64
}

/// A clock like vitest's fake timers: `set_system_time` sets what `Date.now()` returns.
struct FakeClock(Arc<AtomicU64>);

impl FakeClock {
    fn new(now: f64) -> Self {
        Self(Arc::new(AtomicU64::new(now.to_bits())))
    }

    fn set_system_time(&self, now: f64) {
        self.0.store(now.to_bits(), Ordering::SeqCst);
    }

    fn generator(&self) -> UuidV7Generator {
        let now = self.0.clone();
        UuidV7Generator::with_sources(
            Box::new(move || f64::from_bits(now.load(Ordering::SeqCst))),
            Box::new(|bytes| rand::fill(bytes)),
        )
    }
}

mod uuidv7 {
    use super::*;

    #[test]
    fn generates_ordered_uuidv7s_while_preserving_follower_timestamps() {
        let clock = FakeClock::new(TIMESTAMP);
        let mut generator = clock.generator();

        let first = generator.uuidv7(None).unwrap();
        let second = generator.uuidv7(None).unwrap();
        clock.set_system_time(TIMESTAMP - 1.0);
        let after_rollback = generator.uuidv7(None).unwrap();
        clock.set_system_time(TIMESTAMP + 1.0);
        let after_advance = generator.uuidv7(None).unwrap();
        let ordinary_ids = vec![first, second, after_rollback, after_advance];
        let follower_timestamp = TIMESTAMP - 1_000.0;
        let followers = vec![
            generator.uuidv7(Some(follower_timestamp)).unwrap(),
            generator.uuidv7(Some(follower_timestamp)).unwrap(),
        ];

        let re = Regex::new(UUID_V7_RE).unwrap();
        for id in ordinary_ids.iter().chain(&followers) {
            assert!(re.is_match(id), "{id}");
        }
        let mut sorted = ordinary_ids.clone();
        sorted.sort();
        assert_eq!(ordinary_ids, sorted);
        assert_eq!(
            ordinary_ids.iter().collect::<HashSet<_>>().len(),
            ordinary_ids.len()
        );
        assert_eq!(
            ordinary_ids
                .iter()
                .map(|id| parse_timestamp(id))
                .collect::<Vec<_>>(),
            [TIMESTAMP, TIMESTAMP, TIMESTAMP, TIMESTAMP + 1.0]
        );
        assert_eq!(
            followers
                .iter()
                .map(|id| parse_timestamp(id))
                .collect::<Vec<_>>(),
            [follower_timestamp, follower_timestamp]
        );
        assert_eq!(
            followers.iter().collect::<HashSet<_>>().len(),
            followers.len()
        );
    }

    #[test]
    fn uses_fresh_randomness_for_every_uuid_tail() {
        let random_byte = Arc::new(AtomicU8::new(0));
        let mut generator = UuidV7Generator::with_sources(
            Box::new(|| 0.0),
            Box::new(move |bytes| bytes.fill(random_byte.fetch_add(1, Ordering::SeqCst) + 1)),
        );

        let tails = [
            generator.uuidv7(Some(TIMESTAMP)).unwrap()[28..].to_owned(),
            generator.uuidv7(Some(TIMESTAMP)).unwrap()[28..].to_owned(),
        ];
        assert_eq!(tails, ["01010101", "02020202"]);
    }

    // it.each([0, 2 ** 48 - 1])("accepts timestamp boundary %s")
    #[test]
    fn accepts_timestamp_boundary_0() {
        assert_eq!(parse_timestamp(&uuidv7(Some(0.0)).unwrap()), 0.0);
    }

    #[test]
    fn accepts_timestamp_boundary_281474976710655() {
        let timestamp = 2f64.powi(48) - 1.0;
        assert_eq!(
            parse_timestamp(&uuidv7(Some(timestamp)).unwrap()),
            timestamp
        );
    }

    // it.each([-1, 2 ** 48, 1.5, Number.NaN, Number.POSITIVE_INFINITY])("rejects invalid timestamp %s")
    #[test]
    fn rejects_invalid_timestamp_minus_1() {
        assert_eq!(uuidv7(Some(-1.0)), Err(UuidV7Error::InvalidTimestamp));
    }

    #[test]
    fn rejects_invalid_timestamp_281474976710656() {
        assert_eq!(
            uuidv7(Some(2f64.powi(48))),
            Err(UuidV7Error::InvalidTimestamp)
        );
    }

    #[test]
    fn rejects_invalid_timestamp_1_5() {
        assert_eq!(uuidv7(Some(1.5)), Err(UuidV7Error::InvalidTimestamp));
    }

    #[test]
    fn rejects_invalid_timestamp_nan() {
        assert_eq!(uuidv7(Some(f64::NAN)), Err(UuidV7Error::InvalidTimestamp));
    }

    #[test]
    fn rejects_invalid_timestamp_infinity() {
        assert_eq!(
            uuidv7(Some(f64::INFINITY)),
            Err(UuidV7Error::InvalidTimestamp)
        );
    }
}
