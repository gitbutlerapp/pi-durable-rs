//! Port of packages/ai/src/utils/headers.ts at upstream 0b251093e.

use indexmap::IndexMap;

use crate::types::ProviderHeaders;

/// `Object.fromEntries(headers.entries())` of a fetch `Headers`: lower-case names in sorted order, the values of a
/// repeated name joined with `", "` (`set-cookie` keeps its last value, as a record of its separate entries does).
pub fn headers_to_record(headers: &http::HeaderMap) -> IndexMap<String, String> {
    let mut names: Vec<&str> = headers.keys().map(http::HeaderName::as_str).collect();
    names.sort_unstable();
    let mut result = IndexMap::new();
    for name in names {
        let values: Vec<String> = headers
            .get_all(name)
            .iter()
            .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned())
            .collect();
        let value = if name == "set-cookie" {
            values.last().cloned().unwrap_or_default()
        } else {
            values.join(", ")
        };
        result.insert(name.to_owned(), value);
    }
    result
}

pub fn provider_headers_to_record(
    header_sources: &[Option<&ProviderHeaders>],
) -> Option<IndexMap<String, String>> {
    let mut merged: IndexMap<String, (String, String)> = IndexMap::new();
    for source in header_sources.iter().flatten() {
        for (name, value) in source.iter() {
            let normalized_name = name.to_lowercase();
            merged.shift_remove(&normalized_name);
            if let Some(value) = value {
                merged.insert(normalized_name, (name.clone(), value.clone()));
            }
        }
    }
    if merged.is_empty() {
        return None;
    }
    Some(merged.into_values().collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn later_sources_win_and_null_removes() {
        let defaults: ProviderHeaders = [
            ("X-One".to_owned(), Some("1".to_owned())),
            ("x-two".to_owned(), Some("2".to_owned())),
        ]
        .into();
        let overrides: ProviderHeaders = [
            ("x-one".to_owned(), Some("one".to_owned())),
            ("X-Two".to_owned(), None),
        ]
        .into();
        let merged =
            provider_headers_to_record(&[Some(&defaults), None, Some(&overrides)]).unwrap();
        assert_eq!(
            merged,
            IndexMap::from([("x-one".to_owned(), "one".to_owned())])
        );
        assert_eq!(provider_headers_to_record(&[None]), None);
    }

    #[test]
    fn records_fetch_headers() {
        let mut headers = http::HeaderMap::new();
        headers.append("x-b", "1".parse().unwrap());
        headers.append("x-a", "2".parse().unwrap());
        headers.append("x-b", "3".parse().unwrap());
        let record = headers_to_record(&headers);
        assert_eq!(
            record.into_iter().collect::<Vec<_>>(),
            [
                ("x-a".to_owned(), "2".to_owned()),
                ("x-b".to_owned(), "1, 3".to_owned())
            ]
        );
    }
}
