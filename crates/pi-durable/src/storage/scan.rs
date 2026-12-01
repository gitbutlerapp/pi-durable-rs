//! Port of packages/durable/src/storage/scan.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - The requested order is a typed [`ScanOrder`], so upstream's `Invalid scan order` check of a value that is
//!   neither `ascending` nor `descending` happens where the query is decoded; it cannot reach `scan_start`.
//! - `after` is an `i64`: a cursor is JSON that callers only round-trip, and upstream accepts any safe integer in it,
//!   negative ones included.

use chord::json::JsonValue;

use crate::errors::StorageRequestError;
use crate::types::{Cursor, Id, ScanOrder};

/// `Number.MAX_SAFE_INTEGER`.
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

/// Where a built-in storage scan starts: its order and the last ID a previous page returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanStart {
    pub order: ScanOrder,
    pub after: Option<i64>,
}

/// `Number.isSafeInteger(value)` for a JSON value: the integer, when it is one.
pub(crate) fn safe_integer(value: &JsonValue) -> Option<i64> {
    if let Some(integer) = value.as_i64() {
        return (integer.unsigned_abs() as f64 <= MAX_SAFE_INTEGER).then_some(integer);
    }
    if let Some(integer) = value.as_u64() {
        return (integer as f64 <= MAX_SAFE_INTEGER).then_some(integer as i64);
    }
    let number = value.as_f64()?;
    (number.fract() == 0.0 && number.abs() <= MAX_SAFE_INTEGER).then_some(number as i64)
}

fn order_of(value: &JsonValue) -> Option<ScanOrder> {
    match value.as_str()? {
        "ascending" => Some(ScanOrder::Ascending),
        "descending" => Some(ScanOrder::Descending),
        _ => None,
    }
}

fn order_name(order: ScanOrder) -> &'static str {
    match order {
        ScanOrder::Ascending => "ascending",
        ScanOrder::Descending => "descending",
    }
}

/// Resolve a scan's order and position. A cursor continues in the order it was created with, whether the query repeats
/// that order or omits it; a different `order` throws. A cursor without an order, written before scans had one,
/// continues in the scan's default order.
pub fn scan_start(
    requested: Option<ScanOrder>,
    cursor: Option<&Cursor>,
    fallback: ScanOrder,
) -> Result<ScanStart, StorageRequestError> {
    let Some(cursor) = cursor else {
        return Ok(ScanStart {
            order: requested.unwrap_or(fallback),
            after: None,
        });
    };
    let Some(after) = cursor.get("after").and_then(safe_integer) else {
        return Err(StorageRequestError::new("Invalid storage cursor"));
    };
    let stored = match cursor.get("order") {
        None => None,
        Some(value) => match order_of(value) {
            Some(order) => Some(order),
            None => return Err(StorageRequestError::new("Invalid storage cursor")),
        },
    };
    let order = stored.unwrap_or(fallback);
    if let Some(requested) = requested
        && requested != order
    {
        return Err(StorageRequestError::new(format!(
            "The cursor continues a {} scan; the query asks for {}",
            order_name(order),
            order_name(requested)
        )));
    }
    Ok(ScanStart {
        order,
        after: Some(after),
    })
}

/// The continuation of a scan whose last returned item has `id`.
pub fn next_cursor<I: Id>(id: I, order: ScanOrder) -> Cursor {
    let mut cursor = Cursor::new();
    cursor.insert("after".to_owned(), JsonValue::from(id.get()));
    cursor.insert("order".to_owned(), JsonValue::from(order_name(order)));
    cursor
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::EntryId;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    fn cursor(value: JsonValue) -> Cursor {
        value.as_object().cloned().unwrap_or_default()
    }

    #[test]
    fn without_a_cursor_uses_the_requested_order_or_the_fallback() {
        assert_eq!(
            scan_start(None, None, ScanOrder::Descending).unwrap(),
            ScanStart {
                order: ScanOrder::Descending,
                after: None
            }
        );
        assert_eq!(
            scan_start(Some(ScanOrder::Ascending), None, ScanOrder::Descending).unwrap(),
            ScanStart {
                order: ScanOrder::Ascending,
                after: None
            }
        );
    }

    #[test]
    fn a_cursor_continues_in_its_own_order() {
        let next = next_cursor(EntryId(7), ScanOrder::Descending);
        assert_eq!(
            JsonValue::Object(next.clone()),
            json!({ "after": 7, "order": "descending" })
        );
        assert_eq!(
            scan_start(None, Some(&next), ScanOrder::Ascending).unwrap(),
            ScanStart {
                order: ScanOrder::Descending,
                after: Some(7)
            }
        );
        let error = scan_start(
            Some(ScanOrder::Ascending),
            Some(&next),
            ScanOrder::Ascending,
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "The cursor continues a descending scan; the query asks for ascending"
        );
    }

    #[test]
    fn a_cursor_without_an_order_continues_in_the_fallback_order() {
        let old = cursor(json!({ "after": 3.0 }));
        assert_eq!(
            scan_start(None, Some(&old), ScanOrder::Ascending).unwrap(),
            ScanStart {
                order: ScanOrder::Ascending,
                after: Some(3)
            }
        );
    }

    #[test]
    fn malformed_cursors_are_invalid_requests() {
        for value in [
            json!({}),
            json!({ "after": "3" }),
            json!({ "after": 1.5 }),
            json!({ "after": 9_007_199_254_740_992_u64 }),
            json!({ "after": 3, "order": "sideways" }),
        ] {
            let error = scan_start(None, Some(&cursor(value)), ScanOrder::Ascending).unwrap_err();
            assert_eq!(error.to_string(), "Invalid storage cursor");
        }
    }
}
