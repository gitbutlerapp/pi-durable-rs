//! Port of packages/durable/test/storage-memory.ts at upstream 0b251093e.
//!
//! Not ported: the whole file: it is a benchmark driver, not a test file (no cases). It runs
//! `seedStorageBenchmark` and `STORAGE_READ_BENCHMARKS` from `testing/storage-benchmark.ts`, which is out of the
//! port's scope (`sync/paths.toml`: benchmark), in Node workers started with `--expose-gc`, and prints the heap, RSS
//! and disk footprint of the memory, SQLite, store and JSONL storages. Heap and garbage collector measurements have no
//! Rust meaning, and the store and JSONL storages are excluded backends.
