//! Differential tests of `pi_yaml::parse` against `YAML.parse` of yaml 2.9.0 at the pin, through pi-oracle.
//!
//! Each case compares the returned value in the oracle's wire form, or the thrown error's name and message, byte for
//! byte.

mod parse;
