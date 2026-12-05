//! Port of packages/durable/src/storage/sqlite/statements.ts at upstream 0b251093e.
//!
//! The multi-row statements of a commit call, few whatever the number of rows: rows as one JSON array parameter read
//! through `json_each(?)` (one SQL text per table, no bound-parameter limit), and large rows bound column by column in
//! multi-row `VALUES` of a few fixed sizes, so their already JSON-encoded records are not escaped a second time.
//!
//! Deviations from upstream:
//! - `readRows` returns [`SqliteRow`]s, which callers read by column, instead of `T`.
//! - Character counts are UTF-16 code units (`pi_js::utf16_len`), as JavaScript's `.length` counts them.

use serde::Serialize;

use crate::session::core_thread::Returned;
use chord::sqlite::{SqliteError, SqliteExecutor, SqliteRow, SqliteValue};

use super::rows::{Cell, encode_json};

/// The rows `sql` reads for `values`, given as its one JSON array parameter (`json_each(?)`): one statement per chunk.
pub async fn read_rows<V: Serialize>(
    executor: &dyn SqliteExecutor,
    sql: &str,
    values: &[V],
) -> Result<Vec<SqliteRow>, SqliteError> {
    let mut rows = Vec::new();
    let parts: Vec<String> = values.iter().map(|value| encode_json(value)).collect();
    for array in json_arrays(&parts) {
        rows.extend(executor.all(sql, &[SqliteValue::Text(array)]).await?);
    }
    Ok(rows)
}

/// Runs `sql` (a deletion) for `values`, given as its one JSON array parameter: one statement per chunk.
pub async fn run_for_each(
    executor: &dyn SqliteExecutor,
    sql: &str,
    values: &[Cell],
) -> Result<(), SqliteError> {
    let parts: Vec<String> = values.iter().map(encode_json).collect();
    for array in json_arrays(&parts) {
        executor.run(sql, &[SqliteValue::Text(array)]).await?;
    }
    Ok(())
}

// Rows whose string cells hold more characters than this (before escaping) go bound: a second JSON escaping of their
// records costs more than the statements they need.
const LARGE_ROW_CHARACTERS: usize = 8 * 1024;

/// Inserts `rows` (one cell per column, in order) into `table`, then `conflict` (an upsert's clause): the rows of little
/// text from one JSON array parameter per chunk, the same SQL text whatever their number; the large ones bound column by
/// column.
pub async fn insert_rows(
    executor: &dyn SqliteExecutor,
    table: &str,
    columns: &[&str],
    rows: &[Vec<Cell>],
    conflict: &str,
) -> Result<(), SqliteError> {
    let mut small: Vec<String> = Vec::new();
    let mut large: Vec<&[Cell]> = Vec::new();
    for row in rows {
        let mut text = 0;
        for cell in row {
            if let Cell::Text(cell) = cell {
                text += pi_js::utf16_len(cell);
            }
        }
        if text > LARGE_ROW_CHARACTERS {
            large.push(row);
        } else {
            small.push(encode_json(row));
        }
    }
    let names = columns.join(", ");
    if !small.is_empty() {
        let cells = (0..columns.len())
            .map(|index| format!("json_extract(item.value, '$[{index}]')"))
            .collect::<Vec<_>>()
            .join(", ");
        // `WHERE true` keeps SQLite from reading an upsert's `ON` as a join constraint of the `SELECT`.
        let sql = format!(
            "INSERT INTO {table} ({names}) SELECT {cells} FROM json_each(?) AS item WHERE true {conflict}"
        );
        for array in json_arrays(&small) {
            executor.run(&sql, &[SqliteValue::Text(array)]).await?;
        }
    }
    insert_bound(
        executor,
        &format!("INSERT INTO {table} ({names}) VALUES"),
        columns.len(),
        &large,
        conflict,
    )
    .returned()
    .await
}

// Durable Objects bind at most 100 parameters per statement.
const MAX_PARAMETERS: usize = 100;

/// Inserts `rows` with `head` (`INSERT INTO t (columns) VALUES`), `width` cells each, in statements of 1, 2, 4, ... rows
/// up to `MAX_PARAMETERS` cells: few statements, and at most a handful of SQL texts per table for prepared statements.
async fn insert_bound(
    executor: &dyn SqliteExecutor,
    head: &str,
    width: usize,
    rows: &[&[Cell]],
    conflict: &str,
) -> Result<(), SqliteError> {
    let row = format!("({})", vec!["?"; width].join(", "));
    let mut size = 1;
    while size * 2 * width <= MAX_PARAMETERS {
        size *= 2;
    }
    // `size` only shrinks: halved before a chunk to fit the rows left, it is also what the loop then steps over.
    let mut start = 0;
    while start < rows.len() {
        while size > rows.len() - start {
            size /= 2;
        }
        let chunk = &rows[start..start + size];
        let params: Vec<SqliteValue> = chunk
            .iter()
            .flat_map(|row| row.iter().cloned().map(SqliteValue::from))
            .collect();
        executor
            .run(
                &format!("{head} {} {conflict}", vec![row.as_str(); size].join(", ")),
                &params,
            )
            .await?;
        start += size;
    }
    Ok(())
}

// Durable Objects refuse a string over 2 MB, a bound parameter too; 512 Ki characters are at most 1.5 MB of UTF-8.
const MAX_ARRAY_CHARACTERS: usize = 512 * 1024;

/// JSON values `parts`, in order, as JSON arrays of at most `MAX_ARRAY_CHARACTERS` each (a longer value alone).
fn json_arrays(parts: &[String]) -> Vec<String> {
    let mut arrays = Vec::new();
    let mut chunk: Vec<&str> = Vec::new();
    // The array's text: its brackets, its parts and the commas between them.
    let mut length = 2;
    for part in parts {
        let part_length = pi_js::utf16_len(part);
        if !chunk.is_empty() && length + 1 + part_length > MAX_ARRAY_CHARACTERS {
            arrays.push(format!("[{}]", chunk.join(",")));
            chunk.clear();
            length = 2;
        }
        length += usize::from(!chunk.is_empty()) + part_length;
        chunk.push(part);
    }
    if !chunk.is_empty() {
        arrays.push(format!("[{}]", chunk.join(",")));
    }
    arrays
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunks_json_arrays_by_their_length() {
        assert_eq!(json_arrays(&[]), Vec::<String>::new());
        assert_eq!(
            json_arrays(&["1".to_owned(), "[2,3]".to_owned()]),
            vec!["[1,[2,3]]".to_owned()]
        );
        let long = format!("\"{}\"", "x".repeat(MAX_ARRAY_CHARACTERS - 4));
        let arrays = json_arrays(&["1".to_owned(), long.clone(), "2".to_owned()]);
        assert_eq!(
            arrays,
            vec!["[1]".to_owned(), format!("[{long}]"), "[2]".to_owned()]
        );
    }
}
