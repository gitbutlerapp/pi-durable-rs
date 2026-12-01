#!/usr/bin/env python3
# Creates every crate of the workspace from tasks.toml: Cargo.toml, the module tree with one stub file per ported
# upstream file, and the test targets. Run once by bootstrap.sh; it refuses to overwrite an existing crate. After it,
# tasks never edit module declarations: every file they fill already exists and is declared.
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# Internal and external dependencies per crate, decided up front so the lockfile is stable from the first task.
DEPS = {
    "pi-js": ["serde", "serde_json", "ryu-js"],
    "pi-telemetry": ["pi-js", "serde", "serde_json", "thiserror", "tokio", "futures", "rand", "hex", "parking_lot"],
    "pi-schema": ["pi-js", "serde", "serde_json", "thiserror", "regress", "chrono", "idna", "url", "percent-encoding", "indexmap"],
    "chord": ["pi-js", "pi-telemetry", "serde", "serde_json", "thiserror", "tokio", "futures", "async-trait", "rusqlite", "indexmap", "parking_lot"],
    "pi-codemode": ["pi-js", "pi-schema", "serde", "serde_json", "thiserror", "tokio", "futures", "async-trait", "wasmtime", "sha2", "hex", "regex"],
    "pi-ai": ["pi-js", "pi-schema", "pi-telemetry", "serde", "serde_json", "thiserror", "tokio", "futures", "async-trait", "bytes", "http", "reqwest", "tokio-tungstenite", "hyper", "hyper-util", "http-body-util", "url", "base64", "sha2", "hex", "rand", "uuid", "regex", "chrono", "parking_lot", "tracing"],
    "pi-durable": ["pi-js", "chord", "pi-ai", "pi-codemode", "pi-schema", "pi-telemetry", "serde", "serde_json", "thiserror", "tokio", "futures", "async-trait", "rusqlite", "similar", "notify", "libc", "regex", "base64", "uuid", "sha2", "hex", "parking_lot", "indexmap", "tracing"],
    "pi-mcp": ["pi-js", "pi-schema", "serde", "serde_json", "thiserror", "tokio", "futures", "async-trait", "bytes", "http", "reqwest", "hyper", "hyper-util", "http-body-util", "url", "base64", "sha2", "rand", "parking_lot", "libc"],
    "pi-coding-agent": ["pi-js", "pi-ai", "pi-schema", "serde", "serde_json", "thiserror", "tokio", "futures", "async-trait", "regex", "ignore", "chrono", "parking_lot", "libc"],
    "pi-oracle": ["serde", "serde_json", "thiserror", "parking_lot"],
}
DEV_DEPS = ["pretty_assertions", "proptest", "tempfile", "tokio"]
# Test targets per crate besides `<crate>_upstream`: differential tests against the oracle and storage compatibility,
# with the modules several tool tasks share a target through, so no two tasks add declarations to the same main.rs.
EXTRA_TESTS = {
    "pi-schema": ["diff"],
    "chord": ["diff"],
    "pi-ai": ["diff"],
    "pi-durable": ["diff", "compat", "scenarios"],
}
EXTRA_MODULES = {
    ("pi-durable", "diff"): {"crash": "diff-harness-crash", "codemode_journal": "diff-codemode-journal"},
    ("pi-durable", "compat"): {"fixture_dbs": "compat-fixture-dbs", "cross_writer": "compat-cross-writer"},
    ("pi-durable", "scenarios"): {"stage_provider": "scenarios-record", "stage_storage": "scenarios-record", "stage_harness": "scenarios-record"},
}
# Test targets with their own main (no libtest): the scenario scoreboard prints libtest-style lines itself.
NO_HARNESS = {("pi-durable", "scenarios")}
DESCRIPTION = {
    "pi-js": "JSON text, numbers and string lengths exactly as JavaScript computes them",
    "pi-oracle": "Runs upstream TypeScript at the pin for differential tests (dev-only)",
}


def snake(crate):
    return crate.replace("-", "_")


def main():
    tasks = tomllib.loads((ROOT / "tasks.toml").read_text())
    pin = tasks["pin"]
    files = {}  # crate -> {rust path: (upstream, task id)}
    for t in tasks["task"]:
        for kind in ("src", "tests"):
            for upstream, rust in zip(t[f"upstream_{kind}"], t[f"rust_{kind}"]):
                files.setdefault(rust.split("/")[1], {})[rust] = (upstream, t["id"])
    for crate in DEPS:
        files.setdefault(crate, {})
    for crate, entries in sorted(files.items()):
        make_crate(crate, entries, pin)


def make_crate(crate, entries, pin):
    base = ROOT / "crates" / crate
    if base.exists():
        sys.exit(f"{base} exists; scaffold runs once")
    has_upstream = any("/tests/upstream/" in p for p in entries)
    tests = (["upstream"] if has_upstream else []) + EXTRA_TESTS.get(crate, [])
    write(base / "Cargo.toml", cargo_toml(crate, tests))
    if crate == "pi-durable":
        write(ROOT / "fixtures" / "scenarios" / "protected.txt", "")
    stubs = {}
    for rust, (upstream, task) in entries.items():
        stubs[ROOT / rust] = f"//! Port of {upstream} at upstream {pin[:9]}. Task {task}: replace this stub.\n"
    if not any(p.endswith("/src/lib.rs") for p in entries):
        stubs[base / "src/lib.rs"] = f"//! {DESCRIPTION.get(crate, 'Rust port of the in-scope parts of ' + crate)}.\n"
    for name in tests:
        main_rs = base / "tests" / name / "main.rs"
        if main_rs not in stubs:
            what = {
                "upstream": "Upstream tests, one module per upstream test file",
                "diff": "Differential tests against TypeScript at the pin through pi-oracle",
                "compat": "Storage compatibility tests",
                "scenarios": "End-to-end scenarios against TypeScript's recorded runs. Task scenarios-record: replace this stub",
            }[name]
            stubs[main_rs] = f"//! {what}.\n#![allow(dead_code)]\n"
            if (crate, name) in NO_HARNESS:
                stubs[main_rs] += '\nfn main() {\n    println!("test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out");\n}\n'

        for module, task in EXTRA_MODULES.get((crate, name), {}).items():
            stubs[base / "tests" / name / f"{module}.rs"] = f"//! Task {task}: replace this stub.\n"
    for path, text in stubs.items():
        write(path, text)
    declare_modules(base / "src", "lib.rs", pub=True)
    for name in tests:
        declare_modules(base / "tests" / name, "main.rs", pub=False)


def cargo_toml(crate, tests):
    deps = "\n".join(f"{d} = {{ workspace = true }}" for d in DEPS.get(crate, []))
    dev = "\n".join(f"{d} = {{ workspace = true }}" for d in DEV_DEPS if d not in DEPS.get(crate, []))
    if crate != "pi-oracle":
        dev += "\npi-oracle = { workspace = true }"
    targets = "".join(
        f'\n[[test]]\nname = "{snake(crate)}_{t}"\npath = "tests/{t}/main.rs"\n' + ("harness = false\n" if (crate, t) in NO_HARNESS else "")
        for t in tests
    )
    return f"""[package]
name = "{crate}"
edition.workspace = true
version.workspace = true
publish.workspace = true
license.workspace = true
autotests = false

[lints]
workspace = true

[dependencies]
{deps}

[dev-dependencies]
{dev}
{targets}"""


def declare_modules(directory, root_name, pub):
    # Every directory gets its module declarations: in lib.rs/main.rs at the root, else in <dir>/mod.rs.
    for d in sorted({p.parent for p in directory.rglob("*.rs")} | {directory}, key=lambda p: len(p.parts), reverse=True):
        children = sorted(
            {p.stem for p in d.glob("*.rs") if p.name not in ("mod.rs", "lib.rs", "main.rs")}
            | {p.name for p in d.iterdir() if p.is_dir()}
        )
        if not children:
            continue
        if d == directory:
            target = d / root_name
        elif (d.parent / f"{d.name}.rs").exists():
            target = d.parent / f"{d.name}.rs"  # foo.rs next to foo/: declarations go in foo.rs
        else:
            target = d / "mod.rs"
        text = target.read_text() if target.exists() else f"//! Modules of {d.relative_to(ROOT)}.\n"
        keyword = "pub mod" if pub else "mod"
        text += "\n" + "".join(f"{keyword} {c};\n" for c in children)
        write(target, text)


def write(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


if __name__ == "__main__":
    main()
