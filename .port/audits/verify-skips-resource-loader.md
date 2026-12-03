# Audit of verify-skips-resource-loader at 05179952a

AUDIT: findings
FINDINGS:
- [missing-check] crates/pi-coding-agent/tests/upstream/resource_loader.rs:153: the skip for "should prefer project resources over user on name collisions" relies on upstream `loadSkills({ includeDefaults: true })` keeping the user skill when a user and a project skill share a name, and the app's skills section depends on that call (server/src/agent.ts:241); no Rust test calls `load_skills` with `include_defaults: true` and the same skill name in `<agentDir>/skills` and `<cwd>/.pi/skills`. skills.rs `should_detect_name_collisions_and_keep_first_skill` only simulates the collision by hand. Add a test that asserts the surviving `file_path` is the user one, plus the exact collision diagnostic (`type`, `message` `name "collision-skill" collision`, `path`, `winner_path`, `loser_path`).
