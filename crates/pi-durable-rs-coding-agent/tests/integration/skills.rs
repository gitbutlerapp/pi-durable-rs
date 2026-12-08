//! The fixtures `skills`, `skills-collision`, `empty-agent` and `empty-cwd` are in `tests/integration/fixtures/`.

use pi_durable_rs_coding_agent::core::skills::Skill;
use pi_durable_rs_coding_agent::core::source_info::{
    SyntheticSourceInfoOptions, create_synthetic_source_info,
};

fn fixtures_dir() -> String {
    concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/integration/fixtures/skills"
    )
    .to_owned()
}

fn collision_fixtures_dir() -> String {
    concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/integration/fixtures/skills-collision"
    )
    .to_owned()
}

fn join(dir: &str, name: &str) -> String {
    format!("{dir}/{name}")
}

#[derive(Default)]
struct TestSkillOptions<'a> {
    name: &'a str,
    description: &'a str,
    file_path: &'a str,
    base_dir: &'a str,
    disable_model_invocation: Option<bool>,
    source: Option<&'a str>,
}

fn create_test_skill(options: TestSkillOptions<'_>) -> Skill {
    Skill {
        name: options.name.to_owned(),
        description: options.description.to_owned(),
        file_path: options.file_path.to_owned(),
        base_dir: options.base_dir.to_owned(),
        source_info: create_synthetic_source_info(
            options.file_path,
            SyntheticSourceInfoOptions {
                source: options.source.unwrap_or("test").to_owned(),
                ..Default::default()
            },
        ),
        disable_model_invocation: options.disable_model_invocation.unwrap_or(false),
    }
}

mod skills {
    mod loadskillsfromdir {
        use pi_durable_rs_coding_agent::core::skills::{
            LoadSkillsFromDirOptions, load_skills_from_dir,
        };

        use crate::skills::{fixtures_dir, join};

        fn load(dir: &str) -> pi_durable_rs_coding_agent::core::skills::LoadSkillsResult {
            load_skills_from_dir(&LoadSkillsFromDirOptions {
                dir: dir.to_owned(),
                source: "test".to_owned(),
            })
        }

        #[test]
        fn should_load_a_valid_skill() {
            let result = load(&join(&fixtures_dir(), "valid-skill"));

            assert_eq!(result.skills.len(), 1);
            assert_eq!(result.skills[0].name, "valid-skill");
            assert_eq!(
                result.skills[0].description,
                "A valid skill for testing purposes."
            );
            assert_eq!(result.skills[0].source_info.source, "test");
            assert_eq!(result.diagnostics.len(), 0);
        }

        #[test]
        fn should_allow_names_that_don_t_match_parent_directory() {
            let result = load(&join(&fixtures_dir(), "name-mismatch"));

            assert_eq!(result.skills.len(), 1);
            assert_eq!(result.skills[0].name, "different-name");
            assert!(
                !result
                    .diagnostics
                    .iter()
                    .any(|d| d.message.contains("does not match parent directory"))
            );
        }

        #[test]
        fn should_warn_when_name_contains_invalid_characters() {
            let result = load(&join(&fixtures_dir(), "invalid-name-chars"));

            assert_eq!(result.skills.len(), 1);
            assert!(
                result
                    .diagnostics
                    .iter()
                    .any(|d| d.message.contains("invalid characters"))
            );
        }

        #[test]
        fn should_warn_when_name_exceeds_64_characters() {
            let result = load(&join(&fixtures_dir(), "long-name"));

            assert_eq!(result.skills.len(), 1);
            assert!(
                result
                    .diagnostics
                    .iter()
                    .any(|d| d.message.contains("exceeds 64 characters"))
            );
        }

        #[test]
        fn should_warn_and_skip_skill_when_description_is_missing() {
            let result = load(&join(&fixtures_dir(), "missing-description"));

            assert_eq!(result.skills.len(), 0);
            assert!(
                result
                    .diagnostics
                    .iter()
                    .any(|d| d.message.contains("description is required"))
            );
        }

        #[test]
        fn should_ignore_unknown_frontmatter_fields() {
            let result = load(&join(&fixtures_dir(), "unknown-field"));

            assert_eq!(result.skills.len(), 1);
            assert_eq!(result.diagnostics.len(), 0);
        }

        #[test]
        fn should_load_nested_skills_recursively() {
            let result = load(&join(&fixtures_dir(), "nested"));

            assert_eq!(result.skills.len(), 1);
            assert_eq!(result.skills[0].name, "child-skill");
            assert_eq!(result.diagnostics.len(), 0);
        }

        #[test]
        fn should_prefer_a_directory_s_root_skill_md_over_nested_skill_md_files() {
            let result = load(&join(&fixtures_dir(), "root-skill-preferred"));

            assert_eq!(result.skills.len(), 1);
            assert_eq!(result.skills[0].name, "root-skill-preferred");
            assert_eq!(result.skills[0].description, "Root skill should win.");
            assert_eq!(result.diagnostics.len(), 0);
        }

        #[test]
        fn should_skip_files_without_frontmatter() {
            let result = load(&join(&fixtures_dir(), "no-frontmatter"));

            // no-frontmatter has no description, so it should be skipped
            assert_eq!(result.skills.len(), 0);
            assert!(
                result
                    .diagnostics
                    .iter()
                    .any(|d| d.message.contains("description is required"))
            );
        }

        #[test]
        fn should_warn_and_skip_skill_when_yaml_frontmatter_is_invalid() {
            let result = load(&join(&fixtures_dir(), "invalid-yaml"));

            assert_eq!(result.skills.len(), 0);
            assert!(result.diagnostics.iter().any(|d| {
                d.path
                    .as_deref()
                    .is_some_and(|path| path.ends_with("SKILL.md"))
            }));
        }

        #[test]
        fn should_preserve_multiline_descriptions_from_yaml() {
            let result = load(&join(&fixtures_dir(), "multiline-description"));

            assert_eq!(result.skills.len(), 1);
            assert!(result.skills[0].description.contains('\n'));
            assert!(
                result.skills[0]
                    .description
                    .contains("This is a multiline description.")
            );
            assert_eq!(result.diagnostics.len(), 0);
        }

        #[test]
        fn should_warn_when_name_contains_consecutive_hyphens() {
            let result = load(&join(&fixtures_dir(), "consecutive-hyphens"));

            assert_eq!(result.skills.len(), 1);
            assert!(
                result
                    .diagnostics
                    .iter()
                    .any(|d| d.message.contains("consecutive hyphens"))
            );
        }

        #[test]
        fn should_load_all_skills_from_fixture_directory() {
            let result = load(&fixtures_dir());

            // Should load all skills that have descriptions (even with warnings)
            // valid-skill, name-mismatch, invalid-name-chars, long-name, unknown-field, nested/child-skill, consecutive-hyphens
            // NOT: missing-description, no-frontmatter (both missing descriptions)
            assert!(result.skills.len() >= 6);
        }

        #[test]
        fn should_return_empty_for_non_existent_directory() {
            let result = load("/non/existent/path");

            assert_eq!(result.skills.len(), 0);
            assert_eq!(result.diagnostics.len(), 0);
        }

        #[test]
        fn should_use_parent_directory_name_when_name_not_in_frontmatter() {
            // The no-frontmatter fixture has no name in frontmatter, so it should use "no-frontmatter"
            // But it also has no description, so it won't load
            // Let's test with a valid skill that relies on directory name
            let result = load(&join(&fixtures_dir(), "valid-skill"));

            assert_eq!(result.skills.len(), 1);
            assert_eq!(result.skills[0].name, "valid-skill");
        }

        #[test]
        fn should_parse_disable_model_invocation_frontmatter_field() {
            let result = load(&join(&fixtures_dir(), "disable-model-invocation"));

            assert_eq!(result.skills.len(), 1);
            assert_eq!(result.skills[0].name, "disable-model-invocation");
            assert!(result.skills[0].disable_model_invocation);
            // Should not warn about unknown field
            assert!(
                !result
                    .diagnostics
                    .iter()
                    .any(|d| d.message.contains("unknown frontmatter field"))
            );
        }

        #[test]
        fn should_default_disablemodelinvocation_to_false_when_not_specified() {
            let result = load(&join(&fixtures_dir(), "valid-skill"));

            assert_eq!(result.skills.len(), 1);
            assert!(!result.skills[0].disable_model_invocation);
        }
    }

    mod formatskillsforprompt {
        use pi_durable_rs_coding_agent::core::skills::{
            FileReadTool, Skill, format_skills_for_prompt,
        };

        use crate::skills::{TestSkillOptions, create_test_skill};

        fn format(skills: &[Skill]) -> String {
            format_skills_for_prompt(skills, FileReadTool::default())
        }

        #[test]
        fn should_return_empty_string_for_no_skills() {
            let result = format(&[]);
            assert_eq!(result, "");
        }

        #[test]
        fn should_format_skills_as_xml() {
            let skills = [create_test_skill(TestSkillOptions {
                name: "test-skill",
                description: "A test skill.",
                file_path: "/path/to/skill/SKILL.md",
                base_dir: "/path/to/skill",
                ..Default::default()
            })];

            let result = format(&skills);

            assert!(result.contains("<available_skills>"));
            assert!(result.contains("</available_skills>"));
            assert!(result.contains("<skill>"));
            assert!(result.contains("<name>test-skill</name>"));
            assert!(result.contains("<description>A test skill.</description>"));
            assert!(result.contains("<location>/path/to/skill/SKILL.md</location>"));
        }

        #[test]
        fn should_include_intro_text_before_xml() {
            let skills = [create_test_skill(TestSkillOptions {
                name: "test-skill",
                description: "A test skill.",
                file_path: "/path/to/skill/SKILL.md",
                base_dir: "/path/to/skill",
                ..Default::default()
            })];

            let result = format(&skills);
            let xml_start = result.find("<available_skills>").unwrap();
            let intro_text = &result[..xml_start];

            assert!(intro_text.contains("The following skills provide specialized instructions"));
            assert!(intro_text.contains("Use the read tool to load a skill's file"));
        }

        #[test]
        fn should_escape_xml_special_characters() {
            let skills = [create_test_skill(TestSkillOptions {
                name: "test-skill",
                description: "A skill with <special> & \"characters\".",
                file_path: "/path/to/skill/SKILL.md",
                base_dir: "/path/to/skill",
                ..Default::default()
            })];

            let result = format(&skills);

            assert!(result.contains("&lt;special&gt;"));
            assert!(result.contains("&amp;"));
            assert!(result.contains("&quot;characters&quot;"));
        }

        #[test]
        fn should_format_multiple_skills() {
            let skills = [
                create_test_skill(TestSkillOptions {
                    name: "skill-one",
                    description: "First skill.",
                    file_path: "/path/one/SKILL.md",
                    base_dir: "/path/one",
                    ..Default::default()
                }),
                create_test_skill(TestSkillOptions {
                    name: "skill-two",
                    description: "Second skill.",
                    file_path: "/path/two/SKILL.md",
                    base_dir: "/path/two",
                    ..Default::default()
                }),
            ];

            let result = format(&skills);

            assert!(result.contains("<name>skill-one</name>"));
            assert!(result.contains("<name>skill-two</name>"));
            assert_eq!(result.matches("<skill>").count(), 2);
        }

        #[test]
        fn should_exclude_skills_with_disablemodelinvocation_from_prompt() {
            let skills = [
                create_test_skill(TestSkillOptions {
                    name: "visible-skill",
                    description: "A visible skill.",
                    file_path: "/path/visible/SKILL.md",
                    base_dir: "/path/visible",
                    ..Default::default()
                }),
                create_test_skill(TestSkillOptions {
                    name: "hidden-skill",
                    description: "A hidden skill.",
                    file_path: "/path/hidden/SKILL.md",
                    base_dir: "/path/hidden",
                    disable_model_invocation: Some(true),
                    ..Default::default()
                }),
            ];

            let result = format(&skills);

            assert!(result.contains("<name>visible-skill</name>"));
            assert!(!result.contains("<name>hidden-skill</name>"));
            assert_eq!(result.matches("<skill>").count(), 1);
        }

        #[test]
        fn should_return_empty_string_when_all_skills_have_disablemodelinvocation() {
            let skills = [create_test_skill(TestSkillOptions {
                name: "hidden-skill",
                description: "A hidden skill.",
                file_path: "/path/hidden/SKILL.md",
                base_dir: "/path/hidden",
                disable_model_invocation: Some(true),
                ..Default::default()
            })];

            let result = format(&skills);
            assert_eq!(result, "");
        }
    }

    mod loadskills_with_options {
        use pi_durable_rs_coding_agent::core::skills::{
            LoadSkillsOptions, LoadSkillsResult, load_skills,
        };
        use pi_durable_rs_coding_agent::core::source_info::SourceScope;

        use crate::skills::{fixtures_dir, join};

        fn empty_agent_dir() -> String {
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/integration/fixtures/empty-agent"
            )
            .to_owned()
        }

        fn empty_cwd() -> String {
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/integration/fixtures/empty-cwd"
            )
            .to_owned()
        }

        fn load(skill_paths: &[&str]) -> LoadSkillsResult {
            load_skills(&LoadSkillsOptions {
                agent_dir: Some(empty_agent_dir()),
                cwd: empty_cwd(),
                skill_paths: skill_paths.iter().map(|path| (*path).to_owned()).collect(),
                include_defaults: true,
            })
            .unwrap()
        }

        #[test]
        fn should_load_from_explicit_skillpaths() {
            let result = load(&[&join(&fixtures_dir(), "valid-skill")]);
            assert_eq!(result.skills.len(), 1);
            assert_eq!(result.skills[0].source_info.scope, SourceScope::Temporary);
            assert_eq!(result.diagnostics.len(), 0);
        }

        #[test]
        fn should_warn_when_skill_path_does_not_exist() {
            let result = load(&["/non/existent/path"]);
            assert_eq!(result.skills.len(), 0);
            assert!(
                result
                    .diagnostics
                    .iter()
                    .any(|d| d.message.contains("does not exist"))
            );
        }

        /// Set in the child process `should_expand_in_skillpaths` runs.
        const CHILD_ENV: &str = "PI_SKILLS_TEST_TILDE_CHILD";

        #[test]
        fn should_expand_in_skillpaths() {
            // This test runs itself again in a child process with HOME set to a temporary directory, which holds one
            // skill there, so it never reads the real home directory.
            if std::env::var_os(CHILD_ENV).is_none() {
                let home = tempfile::tempdir().unwrap();
                let skill_dir = home.path().join(".pi/agent/skills/home-skill");
                std::fs::create_dir_all(&skill_dir).unwrap();
                std::fs::write(
                    skill_dir.join("SKILL.md"),
                    "---\nname: home-skill\ndescription: A skill in the home directory.\n---\n",
                )
                .unwrap();
                let module = module_path!()
                    .split_once("::")
                    .map_or(module_path!(), |(_, rest)| rest);
                let output = pi_durable_rs_spawn::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        &format!("{module}::should_expand_in_skillpaths"),
                        "--test-threads=1",
                    ])
                    .env("HOME", home.path())
                    .env(CHILD_ENV, "1")
                    .output_blocking()
                    .unwrap();
                let stdout = String::from_utf8_lossy(&output.stdout);
                assert!(
                    output.status.success() && stdout.contains("1 passed"),
                    "{stdout}\n{}",
                    String::from_utf8_lossy(&output.stderr)
                );
                return;
            }

            let home_skills_dir = join(
                &std::env::home_dir().unwrap().to_string_lossy(),
                ".pi/agent/skills",
            );
            let with_tilde = load(&["~/.pi/agent/skills"]).skills;
            let without_tilde = load(&[&home_skills_dir]).skills;
            assert_eq!(with_tilde.len(), without_tilde.len());
            assert_eq!(with_tilde.len(), 1);
        }
    }

    mod collision_handling {
        use std::collections::HashMap;

        use pi_durable_rs_coding_agent::core::skills::{
            LoadSkillsFromDirOptions, Skill, load_skills_from_dir,
        };

        use crate::skills::{collision_fixtures_dir, join};

        struct CollisionWarning {
            skill_path: String,
            message: String,
        }

        #[test]
        fn should_detect_name_collisions_and_keep_first_skill() {
            // Load from first directory
            let first = load_skills_from_dir(&LoadSkillsFromDirOptions {
                dir: join(&collision_fixtures_dir(), "first"),
                source: "first".to_owned(),
            });

            let second = load_skills_from_dir(&LoadSkillsFromDirOptions {
                dir: join(&collision_fixtures_dir(), "second"),
                source: "second".to_owned(),
            });

            // Simulate the collision behavior from loadSkills()
            let mut skill_map: HashMap<String, Skill> = HashMap::new();
            let mut collision_warnings: Vec<CollisionWarning> = Vec::new();

            for skill in first.skills {
                skill_map.insert(skill.name.clone(), skill);
            }

            for skill in second.skills {
                if let Some(existing) = skill_map.get(&skill.name) {
                    collision_warnings.push(CollisionWarning {
                        skill_path: skill.file_path.clone(),
                        message: format!(
                            "name collision: \"{}\" already loaded from {}",
                            skill.name, existing.file_path
                        ),
                    });
                } else {
                    skill_map.insert(skill.name.clone(), skill);
                }
            }

            assert_eq!(skill_map.len(), 1);
            assert_eq!(
                skill_map
                    .get("calendar")
                    .map(|skill| skill.source_info.source.as_str()),
                Some("first")
            );
            assert_eq!(collision_warnings.len(), 1);
            assert!(collision_warnings[0].message.contains("name collision"));
            assert!(!collision_warnings[0].skill_path.is_empty());
        }
    }
}
