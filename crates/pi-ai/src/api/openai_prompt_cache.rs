//! Port of packages/ai/src/api/openai-prompt-cache.ts at upstream 0b251093e.
//!
//! `Array.from(key)` splits a string into code points, which are Rust `char`s.

pub const OPENAI_PROMPT_CACHE_KEY_MAX_LENGTH: usize = 64;

pub fn clamp_openai_prompt_cache_key(key: Option<&str>) -> Option<String> {
    let key = key?;
    let chars: Vec<char> = key.chars().collect();
    if chars.len() <= OPENAI_PROMPT_CACHE_KEY_MAX_LENGTH {
        return Some(key.to_owned());
    }
    Some(chars[..OPENAI_PROMPT_CACHE_KEY_MAX_LENGTH].iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clamps_keys_to_64_code_points() {
        assert_eq!(clamp_openai_prompt_cache_key(None), None);
        assert_eq!(
            clamp_openai_prompt_cache_key(Some("abc")).as_deref(),
            Some("abc")
        );
        let long = "😀".repeat(70);
        let clamped = clamp_openai_prompt_cache_key(Some(&long)).unwrap();
        assert_eq!(clamped.chars().count(), 64);
        assert_eq!(clamped, "😀".repeat(64));
    }
}
