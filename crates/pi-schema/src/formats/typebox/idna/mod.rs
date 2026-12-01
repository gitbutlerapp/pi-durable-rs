//! Port of packages/schema/src/formats/typebox/idna/index.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.

pub mod format;
pub mod hostname;
pub mod idn_hostname;
pub mod label;
pub mod pattern;

pub use hostname::*;
pub use idn_hostname::*;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exports_both_checks() {
        assert!(is_hostname("example.com"));
        assert!(is_idn_hostname("实例.测试"));
    }
}
