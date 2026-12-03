//! sync/case-map.toml against the workspace's sources (port_check's header). Run it with `cargo test --workspace`,
//! which builds every test target before it runs this one.

#[test]
fn maps_every_upstream_case_to_one_state_that_the_sources_confirm() {
    let root = port_check::workspace_root();
    let exe = std::env::current_exe().expect("test binary path");
    let profile_dir =
        port_check::profile_dir(&exe).expect("the test binary is in a cargo profile directory");
    let (rows, sources) = port_check::load(&root, &profile_dir).unwrap_or_else(|e| panic!("{e}"));
    let problems = port_check::check(&rows, &sources);
    let shown: Vec<_> = problems.iter().take(60).map(|p| format!("- {p}")).collect();
    assert!(
        problems.is_empty(),
        "sync/case-map.toml has {} problems (PORTING.md, \"Tests\"); \
         `python3 scripts/case-map.py` proposes rows and `--write` writes them:\n{}{}",
        problems.len(),
        shown.join("\n"),
        if problems.len() > shown.len() {
            format!("\n... and {} more", problems.len() - shown.len())
        } else {
            String::new()
        }
    );
}
