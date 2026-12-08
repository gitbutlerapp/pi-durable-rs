//! A string that grows by appends and that clones share, for streamed text.
//!
//! JavaScript strings are immutable values that V8 builds by concatenation without copying the left side; Rust strings
//! are owned buffers, so a value that keeps every earlier version of a streamed string (pi-ai's partial messages,
//! chord's document revisions) would copy the whole string on every append. pi-ai and chord share this one
//! implementation.

use std::ops::Deref;
use std::sync::{Arc, Mutex, PoisonError};

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// A string that streams grow: pi-ai's text and thinking blocks and tool call argument strings, and chord's JSON
/// strings. A clone shares the buffer, so a value that holds the text costs the same to copy however long it is.
///
/// The text is a prefix of an append-only buffer. [`SharedText::push_str`] on the text that ends where the buffer
/// ends appends in place, growing the buffer by doubling, so streaming a string costs time and memory linear in its
/// length. Appending to an older clone shares the bytes the buffer already holds after it when they are the appended
/// text, as when two copies of a document apply the same append, and otherwise copies its text into a new buffer
/// first. The prefix a value shows never changes.
#[derive(Clone)]
pub struct SharedText {
    buffer: Arc<TextBuffer>,
    /// The prefix's length in bytes.
    len: usize,
}

/// The append-only buffer of a [`SharedText`]: `capacity` bytes at `data`, the first `filled` of them written.
struct TextBuffer {
    data: *mut u8,
    capacity: usize,
    /// Held while an append writes, so the bytes below it are written whenever the lock is free.
    filled: Mutex<usize>,
}

// SAFETY: the bytes below `filled` are never written again, and only the holder of the `filled` lock writes the bytes
// past it; a `SharedText` reads only below its own length, which is at most `filled`.
unsafe impl Send for TextBuffer {}
// SAFETY: as for `Send`.
unsafe impl Sync for TextBuffer {}

impl Drop for TextBuffer {
    fn drop(&mut self) {
        // SAFETY: `data` and `capacity` come from a `Vec<u8>` that `SharedText::from(String)` took apart; bytes need no
        // drop, so a length of 0 frees the allocation.
        drop(unsafe { Vec::from_raw_parts(self.data, 0, self.capacity) });
    }
}

impl SharedText {
    /// An empty text.
    pub fn new() -> Self {
        Self::default()
    }

    /// The text.
    pub fn as_str(&self) -> &str {
        // SAFETY: the first `len` bytes were written, as whole UTF-8 strings, before this value got its length, and are
        // never written again.
        unsafe {
            std::str::from_utf8_unchecked(std::slice::from_raw_parts(self.buffer.data, self.len))
        }
    }

    /// Append `text`: in place when this value ends where the buffer ends and the buffer has room, onto the buffer's
    /// next bytes when they already are `text`, otherwise into a new buffer of twice the length.
    pub fn push_str(&mut self, text: &str) {
        if text.is_empty() {
            return;
        }
        let len = self.len + text.len();
        {
            let mut filled = self
                .buffer
                .filled
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if *filled == self.len && len <= self.buffer.capacity {
                // SAFETY: the bytes from `self.len` to `len` lie past `filled`, which no value shows, and the lock
                // keeps every other writer out until `filled` covers them.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        text.as_ptr(),
                        self.buffer.data.add(self.len),
                        text.len(),
                    );
                }
                *filled = len;
                self.len = len;
                return;
            }
            if len <= *filled {
                // SAFETY: the bytes below `filled` were written under the lock this call holds, and are never written
                // again.
                let next = unsafe {
                    std::slice::from_raw_parts(self.buffer.data.add(self.len), text.len())
                };
                if next == text.as_bytes() {
                    self.len = len;
                    return;
                }
            }
        }
        let mut copy = String::with_capacity(len.max(self.len * 2).max(16));
        copy.push_str(self.as_str());
        copy.push_str(text);
        *self = Self::from(copy);
    }

    /// Appends `character`.
    pub fn push(&mut self, character: char) {
        self.push_str(character.encode_utf8(&mut [0; 4]));
    }

    /// The bytes of the buffer this text keeps alive: its own length, the bytes later appends wrote, and room for more.
    pub fn capacity(&self) -> usize {
        self.buffer.capacity
    }

    /// A weak reference to the buffer, which tests use to check that a value let go of the text.
    pub fn downgrade(&self) -> WeakText {
        WeakText {
            buffer: Arc::downgrade(&self.buffer),
            len: self.len,
        }
    }

    /// Whether `self` and `other` show the same buffer up to the same length.
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.buffer, &other.buffer) && self.len == other.len
    }
}

/// A [`SharedText`] that does not keep its buffer alive, as `std::sync::Weak` is to `Arc`.
#[derive(Clone, Debug)]
pub struct WeakText {
    buffer: std::sync::Weak<TextBuffer>,
    len: usize,
}

impl WeakText {
    /// The text, if some value still holds its buffer.
    pub fn upgrade(&self) -> Option<SharedText> {
        self.buffer.upgrade().map(|buffer| SharedText {
            buffer,
            len: self.len,
        })
    }

    /// How many values hold the buffer.
    pub fn strong_count(&self) -> usize {
        self.buffer.strong_count()
    }
}

impl Default for SharedText {
    fn default() -> Self {
        Self::from(String::new())
    }
}

impl From<String> for SharedText {
    /// Takes the string's allocation as the buffer, without copying.
    fn from(text: String) -> Self {
        let mut bytes = std::mem::ManuallyDrop::new(text.into_bytes());
        let len = bytes.len();
        Self {
            buffer: Arc::new(TextBuffer {
                data: bytes.as_mut_ptr(),
                capacity: bytes.capacity(),
                filled: Mutex::new(len),
            }),
            len,
        }
    }
}

impl From<&str> for SharedText {
    fn from(text: &str) -> Self {
        Self::from(text.to_owned())
    }
}

impl From<&String> for SharedText {
    fn from(text: &String) -> Self {
        Self::from(text.clone())
    }
}

impl From<SharedText> for String {
    fn from(text: SharedText) -> Self {
        text.as_str().to_owned()
    }
}

impl From<&SharedText> for String {
    fn from(text: &SharedText) -> Self {
        text.as_str().to_owned()
    }
}

impl Deref for SharedText {
    type Target = str;

    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl AsRef<str> for SharedText {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl std::borrow::Borrow<str> for SharedText {
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

impl std::fmt::Display for SharedText {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::fmt::Debug for SharedText {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(self.as_str(), f)
    }
}

impl std::fmt::Write for SharedText {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        self.push_str(text);
        Ok(())
    }
}

impl<'a> Extend<&'a str> for SharedText {
    fn extend<I: IntoIterator<Item = &'a str>>(&mut self, iter: I) {
        for text in iter {
            self.push_str(text);
        }
    }
}

impl PartialEq for SharedText {
    fn eq(&self, other: &Self) -> bool {
        // Two clones of one text are equal without reading it.
        self.ptr_eq(other) || self.as_str() == other.as_str()
    }
}

impl Eq for SharedText {}

impl PartialOrd for SharedText {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SharedText {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.as_str().cmp(other.as_str())
    }
}

impl std::hash::Hash for SharedText {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}

macro_rules! shared_text_eq {
    ($($other:ty),+) => {$(
        impl PartialEq<$other> for SharedText {
            fn eq(&self, other: &$other) -> bool {
                self.as_str() == AsRef::<str>::as_ref(other)
            }
        }

        impl PartialEq<SharedText> for $other {
            fn eq(&self, other: &SharedText) -> bool {
                AsRef::<str>::as_ref(self) == other.as_str()
            }
        }
    )+};
}

shared_text_eq!(str, &str, String);

impl Serialize for SharedText {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for SharedText {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer).map(Self::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_text_appends_in_place_and_keeps_older_clones() {
        let mut text = SharedText::from(String::with_capacity(16));
        text.push_str("ab");
        let older = text.clone();
        text.push_str("cd");
        // The tip appended in place: both show one buffer.
        assert!(Arc::ptr_eq(&text.buffer, &older.buffer));
        assert_eq!(text, "abcd");
        assert_eq!(older, "ab");

        // Appending to the older clone copies it, and leaves the newer text as it was.
        let mut branch = older.clone();
        branch.push_str("x");
        assert_eq!(branch, "abx");
        assert_eq!(text, "abcd");
        assert_eq!(older, "ab");
        assert!(!Arc::ptr_eq(&branch.buffer, &text.buffer));

        let mut grown = SharedText::new();
        let mut snapshots = Vec::new();
        for index in 0..1000 {
            grown.push_str(&index.to_string());
            snapshots.push(grown.clone());
        }
        let mut expected = String::new();
        for (index, snapshot) in snapshots.iter().enumerate() {
            expected.push_str(&index.to_string());
            assert_eq!(snapshot.as_str(), expected);
        }
    }

    #[test]
    fn shared_text_older_clones_share_an_append_the_buffer_already_holds() {
        let mut text = SharedText::from(String::with_capacity(16));
        text.push_str("ab");
        let mut older = text.clone();
        text.push_str("cd");
        older.push_str("cd");
        assert!(older.ptr_eq(&text));
        // A different append copies.
        let mut other = text.clone();
        text.push_str("ef");
        other.push_str("eg");
        assert!(!Arc::ptr_eq(&other.buffer, &text.buffer));
        assert_eq!(other, "abcdeg");
        assert_eq!(text, "abcdef");
        // Past the bytes the buffer holds, it copies too.
        let mut longer = SharedText::from("abcd");
        longer.push_str("efgh");
        assert_eq!(longer, "abcdefgh");
    }

    #[test]
    fn shared_text_clones_append_from_other_threads() {
        let mut text = SharedText::from(String::with_capacity(64));
        text.push_str("start");
        let handles: Vec<_> = (0..8)
            .map(|index| {
                let mut text = text.clone();
                std::thread::spawn(move || {
                    for _ in 0..100 {
                        text.push_str(&index.to_string());
                    }
                    text
                })
            })
            .collect();
        for (index, handle) in handles.into_iter().enumerate() {
            let text = handle.join().unwrap();
            assert_eq!(text, format!("start{}", index.to_string().repeat(100)));
        }
        assert_eq!(text, "start");
    }
}
