//! Port of packages/durable/src/images/exif.ts at upstream 0b251093e.
//!
//! Deviations from upstream: a read past the end of `bytes` is 0, what JavaScript's bitwise operators make of the
//! `undefined` such a read gives; offsets are `u64`, so an offset read from the file cannot overflow.

// EXIF orientation of JPEG and WebP files, read from the bytes without decoding the image.

/// The EXIF orientation of a JPEG or WebP, 1 to 8; 1 when absent or unreadable.
pub fn exif_orientation(bytes: &[u8]) -> u32 {
    let Some(tiff) = tiff_start(bytes) else {
        return 1;
    };
    let length = bytes.len() as u64;
    if tiff + 8 > length {
        return 1;
    }
    let little = byte(bytes, tiff) == 0x49 && byte(bytes, tiff + 1) == 0x49;
    let u16_at = |at: u64| -> u32 {
        let (a, b) = (byte(bytes, at), byte(bytes, at + 1));
        if little { a | (b << 8) } else { (a << 8) | b }
    };
    let u32_at = |at: u64| -> u32 {
        let [a, b, c, d] = [0, 1, 2, 3].map(|index| byte(bytes, at + index));
        if little {
            a | (b << 8) | (c << 16) | (d << 24)
        } else {
            (a << 24) | (b << 16) | (c << 8) | d
        }
    };
    let directory = tiff + u64::from(u32_at(tiff + 4));
    if directory + 2 > length {
        return 1;
    }
    let entries = u16_at(directory);
    for index in 0..u64::from(entries) {
        let entry = directory + 2 + index * 12;
        if entry + 12 > length {
            return 1;
        }
        // Tag 0x0112 is Orientation, a SHORT whose value sits in the entry.
        if u16_at(entry) == 0x0112 {
            let value = u16_at(entry + 8);
            return if (1..=8).contains(&value) { value } else { 1 };
        }
    }
    1
}

/// The byte at `at`, 0 past the end.
fn byte(bytes: &[u8], at: u64) -> u32 {
    usize::try_from(at)
        .ok()
        .and_then(|at| bytes.get(at))
        .map_or(0, |&byte| u32::from(byte))
}

/// Where the TIFF header of a JPEG's APP1 or a WebP's EXIF chunk starts; `None` when there is none.
fn tiff_start(bytes: &[u8]) -> Option<u64> {
    let length = bytes.len() as u64;
    if bytes.first() == Some(&0xff) && bytes.get(1) == Some(&0xd8) {
        let mut offset = 2u64;
        while offset + 4 <= length {
            if byte(bytes, offset) != 0xff {
                return None;
            }
            let marker = byte(bytes, offset + 1);
            if marker == 0xff {
                offset += 1;
                continue;
            }
            if marker == 0xe1 && is_exif_header(bytes, offset + 4) {
                return Some(offset + 10);
            }
            offset += 2 + u64::from((byte(bytes, offset + 2) << 8) | byte(bytes, offset + 3));
        }
        return None;
    }
    if ascii(bytes, 0, "RIFF") && ascii(bytes, 8, "WEBP") {
        let mut offset = 12u64;
        while offset + 8 <= length {
            let size = u64::from(
                byte(bytes, offset + 4)
                    | (byte(bytes, offset + 5) << 8)
                    | (byte(bytes, offset + 6) << 16)
                    | (byte(bytes, offset + 7) << 24),
            );
            // Some WebP files prefix the TIFF header with "Exif\0\0".
            if ascii(bytes, offset, "EXIF") {
                return Some(if is_exif_header(bytes, offset + 8) {
                    offset + 14
                } else {
                    offset + 8
                });
            }
            // RIFF chunks are padded to an even size.
            offset += 8 + size + (size % 2);
        }
    }
    None
}

fn is_exif_header(bytes: &[u8], offset: u64) -> bool {
    ascii(bytes, offset, "Exif")
        && at(bytes, offset + 4) == Some(0)
        && at(bytes, offset + 5) == Some(0)
}

fn ascii(bytes: &[u8], offset: u64, text: &str) -> bool {
    text.bytes()
        .enumerate()
        .all(|(index, char)| at(bytes, offset + index as u64) == Some(char))
}

/// The byte at `at`, `None` past the end.
fn at(bytes: &[u8], at: u64) -> Option<u8> {
    usize::try_from(at)
        .ok()
        .and_then(|at| bytes.get(at))
        .copied()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_1_for_bytes_without_exif() {
        assert_eq!(exif_orientation(&[]), 1);
        assert_eq!(exif_orientation(&[0xff, 0xd8, 0xff, 0xe1]), 1);
    }
}
