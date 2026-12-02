//! Port of packages/chord/src/output.ts at upstream 0b251093e. Task chord-output: replace this stub.

// early: needed by durable-types

/// UTF-8 byte length of `content`. Upstream counts a lone surrogate as U+FFFD, three bytes; a Rust string holds
/// none, so this is the string's length in bytes.
pub fn utf8_byte_length(content: &str) -> usize {
    content.len()
}

// early: needed by durable-tools-2

/// The last character boundary at or before `index`.
pub fn character_end(bytes: &[u8], index: usize) -> usize {
    let mut end = index;
    while end > 0 && (bytes.get(end).copied().unwrap_or(0) & 0xc0) == 0x80 {
        end -= 1;
    }
    end
}
