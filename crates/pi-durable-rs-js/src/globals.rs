//! The JavaScript globals that read the clock or randomness: `Date.now()`, `performance.now()`, `Math.random()` and
//! `crypto.getRandomValues()`. Code calls these wherever the TypeScript pi calls the globals, so a test runner can fix
//! all of them at once, as the TypeScript runner that recorded crates/pi-durable-rs/tests/scenarios/fixtures/expected/
//! replaced the globals before the code loaded.
//!
//! By default they read the system clock, a monotonic clock from the first call, and the OS's randomness. With the
//! `test-hooks` cargo feature, `set_globals` replaces them for the whole process until it is called again with `None`,
//! `set_thread_globals` for the calling thread. The app's build leaves the feature off, so every read goes straight to
//! the system.

#[cfg(feature = "test-hooks")]
use std::sync::RwLock;
use std::sync::{Arc, LazyLock};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Replacements for the globals, as a test runner gives them.
pub trait Globals: Send + Sync {
    /// `Date.now()`: epoch milliseconds.
    fn date_now(&self) -> f64;
    /// `performance.now()`: milliseconds since an origin, monotonic.
    fn performance_now(&self) -> f64;
    /// `Math.random()`: a float in `[0, 1)`.
    fn math_random(&self) -> f64;
    /// `crypto.getRandomValues()` on bytes.
    fn get_random_values(&self, bytes: &mut [u8]);
}

#[cfg(feature = "test-hooks")]
static GLOBALS: RwLock<Option<Arc<dyn Globals>>> = RwLock::new(None);

/// The origin of the default `performance.now()`.
static ORIGIN: LazyLock<Instant> = LazyLock::new(Instant::now);

/// `performance.timeOrigin`: the wall-clock time, in epoch milliseconds, of the default `performance.now()`'s zero.
/// It reads the system clocks and never the replaced globals, as the TypeScript scenario runner left
/// `performance.timeOrigin` alone.
pub fn time_origin() -> f64 {
    static TIME_ORIGIN: LazyLock<f64> = LazyLock::new(|| {
        let wall = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0.0, |elapsed| elapsed.as_secs_f64() * 1000.0);
        wall - ORIGIN.elapsed().as_secs_f64() * 1000.0
    });
    *TIME_ORIGIN
}

/// Replaces the globals for the whole process, or restores the defaults with `None`. Returns the replaced ones.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn set_globals(globals: Option<Arc<dyn Globals>>) -> Option<Arc<dyn Globals>> {
    let mut slot = GLOBALS
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    std::mem::replace(&mut *slot, globals)
}

/// The replacements `set_globals` or `set_thread_globals` installed, if any. Code with a clock of its own that tests control, such as tokio's
/// paused clock, reads it only when the globals are replaced. Always `None` without the `test-hooks` feature.
pub fn replaced() -> Option<Arc<dyn Globals>> {
    current()
}

#[cfg(feature = "test-hooks")]
thread_local! {
    static THREAD_GLOBALS: std::cell::RefCell<Option<Arc<dyn Globals>>> = const { std::cell::RefCell::new(None) };
}

/// Replaces the globals for the calling thread only, over the process-wide ones, or removes the replacement with
/// `None`. Returns the replaced ones. For tests on a current-thread runtime, where every task of the test runs on the
/// test's thread, so tests that run at the same time on other threads keep the real clock.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn set_thread_globals(globals: Option<Arc<dyn Globals>>) -> Option<Arc<dyn Globals>> {
    THREAD_GLOBALS.with(|slot| std::mem::replace(&mut *slot.borrow_mut(), globals))
}

#[cfg(feature = "test-hooks")]
fn current() -> Option<Arc<dyn Globals>> {
    if let Some(globals) = THREAD_GLOBALS.with(|slot| slot.borrow().clone()) {
        return Some(globals);
    }
    GLOBALS
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

/// Without the `test-hooks` feature nothing replaces the globals, so every read goes to the system.
#[cfg(not(feature = "test-hooks"))]
fn current() -> Option<Arc<dyn Globals>> {
    None
}

/// `Date.now()`.
pub fn date_now() -> f64 {
    match current() {
        Some(globals) => globals.date_now(),
        None => SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0.0, |elapsed| elapsed.as_millis() as f64),
    }
}

/// `performance.now()`.
pub fn performance_now() -> f64 {
    match current() {
        Some(globals) => globals.performance_now(),
        None => ORIGIN.elapsed().as_secs_f64() * 1000.0,
    }
}

/// `Math.random()`.
pub fn math_random() -> f64 {
    match current() {
        Some(globals) => globals.math_random(),
        None => rand::random::<f64>(),
    }
}

/// `crypto.getRandomValues()` on bytes.
pub fn get_random_values(bytes: &mut [u8]) {
    match current() {
        Some(globals) => globals.get_random_values(bytes),
        None => rand::fill(bytes),
    }
}

/// mulberry32, the generator the TypeScript scenario runner gave `Math.random()`: a 32-bit state, floats in `[0, 1)`.
#[derive(Debug, Clone)]
pub struct Mulberry32 {
    state: u32,
}

impl Mulberry32 {
    /// A generator that starts from `seed`.
    pub fn new(seed: u32) -> Self {
        Self { state: seed }
    }

    /// The next float in `[0, 1)`.
    pub fn next_f64(&mut self) -> f64 {
        self.state = self.state.wrapping_add(0x6d2b_79f5);
        let mut t = self.state;
        t = (t ^ (t >> 15)).wrapping_mul(t | 1);
        t ^= t.wrapping_add((t ^ (t >> 7)).wrapping_mul(t | 61));
        f64::from(t ^ (t >> 14)) / 4_294_967_296.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mulberry32_gives_the_runners_sequence() {
        // mulberry32(1) in JavaScript: 0.6270739405881613, 0.002735721180215478, 0.5274470399599522.
        let mut random = Mulberry32::new(1);
        assert_eq!(random.next_f64(), 0.6270739405881613);
        assert_eq!(random.next_f64(), 0.002735721180215478);
        assert_eq!(random.next_f64(), 0.5274470399599522);
    }

    #[test]
    fn the_defaults_read_the_system() {
        assert!(date_now() > 1.7e12);
        let first = performance_now();
        assert!(performance_now() >= first);
        assert!((0.0..1.0).contains(&math_random()));
    }

    #[test]
    fn the_time_origin_is_the_wall_clock_time_of_the_monotonic_clocks_zero() {
        let wall = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs_f64()
            * 1000.0;
        let origin = time_origin();
        // The default clocks: no replacement is installed in this crate's unit tests.
        let monotonic = ORIGIN.elapsed().as_secs_f64() * 1000.0;
        assert!((origin + monotonic - wall).abs() < 1000.0);
        assert_eq!(time_origin(), origin);
    }
}
