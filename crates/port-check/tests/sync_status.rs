//! scripts/sync-status.py, the sync's view of upstream commits: its classification against a scratch repository, and
//! the partial rows of sync/paths.toml (copies of upstream code, docs/decisions-for-david.md D9) against the mirror.

use std::process::Command;

fn sync_status(command: &str) {
    let root = port_check::workspace_root();
    let output = Command::new("python3")
        .arg(root.join("scripts/sync-status.py"))
        .arg(command)
        .current_dir(&root)
        .output()
        .expect("python3 runs (the dev shell has it)");
    assert!(
        output.status.success(),
        "scripts/sync-status.py {command} failed:\n{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn a_commit_is_in_scope_for_a_copy_only_when_it_changes_a_copied_declaration() {
    sync_status("self-test");
}

#[test]
fn every_copied_declaration_exists_upstream_and_in_its_rust_file() {
    sync_status("check");
}
