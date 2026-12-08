//! - A `CodemodeWasmModule` is a `wasmtime::Module` compiled on one engine shared by every VM (`engine()`). The engine
//!   has epoch interruption on, which stops a run that spins inside wasm.
//! - The default module is `crates/pi-durable-rs-codemode/wasm/quickjs.wasm`, embedded in the binary. It is the file of the
//!   `quickjs-wasi` npm package the TypeScript pi uses, so the engine and the codemode VM fingerprint are the same.
//! - Loading is synchronous: compiling takes about a second of CPU, and a caller on an async runtime runs it with
//!   `spawn_blocking`.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Mutex, OnceLock};

use wasmtime::{Config, Engine, Module};

/// The npm package `QUICKJS_WASM` comes from, as `quickjs.wasm` in its root.
pub const QUICKJS_WASM_PACKAGE: &str = "quickjs-wasi";

/// The version of `QUICKJS_WASM_PACKAGE` that `QUICKJS_WASM` comes from.
pub const QUICKJS_WASM_VERSION: &str = "3.6.2";

/// The sha256 of `QUICKJS_WASM`, as hex.
pub const QUICKJS_WASM_SHA256: &str =
    "d4c9375f2b1ca4dc95f72c8aa2982a7a9951ac8011490d79c6582df732b4bbd9";

/// `quickjs-wasi/quickjs.wasm` of `QUICKJS_WASM_VERSION`, byte for byte.
pub const QUICKJS_WASM: &[u8] = include_bytes!("../wasm/quickjs.wasm");

/// The key the embedded module is cached under, the specifier the `quickjs-wasi` package resolves by default.
const DEFAULT_SPECIFIER: &str = "quickjs-wasi/quickjs.wasm";

/// Wasm frames run on the native stack of the thread that calls into the VM. The TypeScript pi runs them on a Node
/// worker's stack, 4 MiB (`resourceLimits.stackSizeMb` defaults to 4), and so does wasmtime here. QuickJS guards its
/// own stack in linear memory (`MAX_STACK_SIZE`, 512 KiB at most), and for ordinary recursion that guard trips first,
/// so deep recursion is a catchable `RangeError`. Built-ins that recurse with small frames in linear memory but large
/// native frames run out of the native stack first, as on Node: `JSON.stringify` of an array nested about 17,000 levels
/// deep (about 20,500 on Node) traps, and the execution fails with `RangeError: Maximum call stack size exceeded`.
/// `runtime::worker` gives every execution thread a stack larger than this.
pub const MAX_WASM_STACK: usize = 4 * 1024 * 1024;

/// A compiled `quickjs-wasi/quickjs.wasm`. Cheap to clone; clones share the compiled code.
#[derive(Clone)]
pub struct CodemodeWasmModule {
    module: Module,
}

impl CodemodeWasmModule {
    /// The compiled module.
    pub fn module(&self) -> &Module {
        &self.module
    }

    /// The engine the module was compiled on.
    pub fn engine(&self) -> &Engine {
        self.module.engine()
    }
}

impl std::fmt::Debug for CodemodeWasmModule {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CodemodeWasmModule").finish_non_exhaustive()
    }
}

/// Why `load_quickjs_wasm` failed.
#[derive(Debug, Clone, thiserror::Error)]
pub enum LoadQuickJsWasmError {
    /// The file could not be read.
    #[error("{0}")]
    Read(String),
    /// The bytes are not a module wasmtime can compile.
    #[error("{0}")]
    Compile(String),
}

/// The engine every QuickJS module is compiled on and every VM runs in.
pub fn engine() -> &'static Engine {
    static ENGINE: OnceLock<Engine> = OnceLock::new();
    ENGINE.get_or_init(|| {
        let mut config = Config::new();
        config.epoch_interruption(true);
        config.max_wasm_stack(MAX_WASM_STACK);
        // Unused (VMs run synchronously), but wasmtime requires it to exceed the wasm stack.
        config.async_stack_size(MAX_WASM_STACK + 1024 * 1024);
        Engine::new(&config).expect("the wasmtime configuration is valid")
    })
}

fn modules() -> &'static Mutex<HashMap<String, CodemodeWasmModule>> {
    static MODULES: OnceLock<Mutex<HashMap<String, CodemodeWasmModule>>> = OnceLock::new();
    MODULES.get_or_init(Default::default)
}

/// Read and compile the QuickJS wasm once per path. `path` defaults to the embedded copy of the file in the
/// `quickjs-wasi` package; pass it when that file lives elsewhere. A failed load is retried on the next call.
pub fn load_quickjs_wasm(path: Option<&Path>) -> Result<CodemodeWasmModule, LoadQuickJsWasmError> {
    let resolved = match path {
        Some(path) => path.to_string_lossy().into_owned(),
        None => DEFAULT_SPECIFIER.to_owned(),
    };
    // Held while compiling, so concurrent first loads compile once.
    let mut modules = modules()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(module) = modules.get(&resolved) {
        return Ok(module.clone());
    }
    let bytes = match path {
        Some(path) => std::borrow::Cow::Owned(
            std::fs::read(path).map_err(|error| LoadQuickJsWasmError::Read(error.to_string()))?,
        ),
        None => std::borrow::Cow::Borrowed(QUICKJS_WASM),
    };
    let module = Module::new(engine(), &bytes)
        .map_err(|error| LoadQuickJsWasmError::Compile(error.to_string()))?;
    let module = CodemodeWasmModule { module };
    modules.insert(resolved, module.clone());
    Ok(module)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    #[test]
    fn embedded_wasm_is_the_quickjs_wasi_file() {
        assert_eq!(QUICKJS_WASM.len(), 637_405);
        assert_eq!(
            hex::encode(Sha256::digest(QUICKJS_WASM)),
            QUICKJS_WASM_SHA256
        );
    }

    #[test]
    fn third_party_notices_name_the_embedded_quickjs_wasi_version() {
        let notices = include_str!("../THIRD-PARTY-NOTICES");
        let entry = format!("\n{QUICKJS_WASM_PACKAGE} {QUICKJS_WASM_VERSION} (");
        assert!(notices.contains(&entry), "no notice for {entry:?}");
    }

    #[test]
    fn loads_once_per_path() {
        let first = load_quickjs_wasm(None).unwrap();
        let second = load_quickjs_wasm(None).unwrap();
        assert!(Module::same(first.module(), second.module()));
        let imports: Vec<String> = first
            .module()
            .imports()
            .map(|import| format!("{}.{}", import.module(), import.name()))
            .collect();
        assert_eq!(imports.len(), 12);
        assert!(imports.contains(&"env.host_call".to_owned()));
        assert!(imports.contains(&"wasi_snapshot_preview1.clock_time_get".to_owned()));
    }

    #[test]
    fn a_failed_load_is_retried() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("quickjs.wasm");
        let error = load_quickjs_wasm(Some(&path)).unwrap_err();
        assert!(matches!(error, LoadQuickJsWasmError::Read(_)));
        std::fs::write(&path, b"not wasm").unwrap();
        assert!(matches!(
            load_quickjs_wasm(Some(&path)).unwrap_err(),
            LoadQuickJsWasmError::Compile(_)
        ));
        std::fs::write(&path, QUICKJS_WASM).unwrap();
        load_quickjs_wasm(Some(&path)).unwrap();
    }
}
