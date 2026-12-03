//! Port of packages/coding-agent/test/resource-loader.test.ts at upstream 0b251093e.
//!
//! Partly ported. `DefaultResourceLoader` is out of scope (PLAN.md section 2): the app calls `loadProjectContextFiles`,
//! `loadSkills` and `SettingsManager.getSkillPaths` directly (server/src/agent.ts, `piSetupExtension`), and nothing in
//! the app or pi-durable constructs a `DefaultResourceLoader`. Its cases that check behaviour the app gets through
//! those calls are ported against the app's calls, with upstream's files and assertions:
//! - The context file cases call `loadProjectContextFiles({ cwd, agentDir })`, which is what `reload()` stores as
//!   `getAgentsFiles().agentsFiles` when neither `noContextFiles` nor `agentsFilesOverride` is set.
//! - The skill discovery cases call `loadSkills({ cwd, agentDir, skillPaths, includeDefaults: true })` with
//!   `skillPaths` from `SettingsManager.create(cwd, agentDir).getSkillPaths()`, as the app does. `reload()` finds the
//!   same files through the package manager's auto-discovery and calls `loadSkills` with `includeDefaults: false`.
//!
//! The other cases have a skip line saying which behaviour the app has no call path to.

use std::fs;
use std::os::unix::fs::symlink;

use pi_coding_agent::core::diagnostics::{
    ResourceCollision, ResourceDiagnostic, ResourceDiagnosticType, ResourceType,
};
use pi_coding_agent::core::resource_loader::{
    ContextFile, LoadProjectContextFilesOptions, load_project_context_files, take_console_errors,
};
use pi_coding_agent::core::settings_manager::{SettingsManager, SettingsManagerCreateOptions};
use pi_coding_agent::core::skills::{LoadSkillsOptions, LoadSkillsResult, load_skills};

fn join(dir: &str, name: &str) -> String {
    format!("{dir}/{name}")
}

fn write(path: &str, content: &str) {
    fs::write(path, content).unwrap();
}

mod defaultresourceloader {
    use super::*;

    /// `beforeEach`: a temp dir with `agent` and `project` in it.
    struct Fixture {
        _dir: tempfile::TempDir,
        temp_dir: String,
        agent_dir: String,
        cwd: String,
    }

    fn setup() -> Fixture {
        let dir = tempfile::Builder::new()
            .prefix("rl-test-")
            .tempdir()
            .unwrap();
        let temp_dir = dir.path().to_str().unwrap().to_owned();
        let agent_dir = join(&temp_dir, "agent");
        let cwd = join(&temp_dir, "project");
        fs::create_dir_all(&agent_dir).unwrap();
        fs::create_dir_all(&cwd).unwrap();
        Fixture {
            _dir: dir,
            temp_dir,
            agent_dir,
            cwd,
        }
    }

    /// `loadProjectContextFiles({ cwd, agentDir })`, what `reload()` stores as `getAgentsFiles().agentsFiles`.
    fn agents_files(cwd: &str, agent_dir: &str) -> Vec<ContextFile> {
        load_project_context_files(&LoadProjectContextFilesOptions {
            cwd: cwd.to_owned(),
            agent_dir: agent_dir.to_owned(),
        })
        .unwrap()
    }

    /// The app's skill loading (server/src/agent.ts): `loadSkills` with the settings' skill paths and the defaults.
    fn app_skills(f: &Fixture) -> LoadSkillsResult {
        let skill_paths = SettingsManager::create(
            &f.cwd,
            Some(&f.agent_dir),
            SettingsManagerCreateOptions::default(),
        )
        .unwrap()
        .get_skill_paths()
        .unwrap();
        load_skills(&LoadSkillsOptions {
            cwd: f.cwd.clone(),
            agent_dir: Some(f.agent_dir.clone()),
            skill_paths,
            include_defaults: true,
        })
        .unwrap()
    }

    mod reload {
        use super::*;

        // skip: should initialize with empty results before reload: out-of-scope: DefaultResourceLoader getters; the app never constructs a DefaultResourceLoader
        // skip: should not treat a project manifest as the owner of a project extension: out-of-scope: extension and package loading; the app loads pi-durable extensions and never constructs a DefaultResourceLoader
        // skip: should warn about host dependencies in an extension package manifest: out-of-scope: extension and package loading; the app loads pi-durable extensions and never constructs a DefaultResourceLoader
        // skip: should warn and keep loading when a configured package cannot be installed: out-of-scope: extension and package loading; the app loads pi-durable extensions and never constructs a DefaultResourceLoader
        // skip: should point temporary extension sources at the source instead of pi remove: out-of-scope: extension and package loading; the app loads pi-durable extensions and never constructs a DefaultResourceLoader
        // skip: should point project extension packages at pi remove --local: out-of-scope: extension and package loading; the app loads pi-durable extensions and never constructs a DefaultResourceLoader
        // skip: should warn once about a failing install when project trust is resolved: out-of-scope: extension and package loading; the app loads pi-durable extensions and never constructs a DefaultResourceLoader
        // skip: should fail when an extension package manifest cannot be parsed: out-of-scope: extension and package loading; the app loads pi-durable extensions and never constructs a DefaultResourceLoader

        #[test]
        fn should_discover_skills_from_agentdir() {
            let f = setup();
            let skills_dir = join(&f.agent_dir, "skills");
            fs::create_dir_all(&skills_dir).unwrap();
            write(
                &join(&skills_dir, "test-skill.md"),
                "---
name: test-skill
description: A test skill
---
Skill content here.",
            );

            let LoadSkillsResult { skills, .. } = app_skills(&f);

            assert!(skills.iter().any(|s| s.name == "test-skill"));
        }

        #[test]
        fn should_ignore_extra_markdown_files_in_auto_discovered_skill_dirs() {
            let f = setup();
            let skill_dir = join(
                &join(&join(&f.agent_dir, "skills"), "pi-skills"),
                "browser-tools",
            );
            fs::create_dir_all(&skill_dir).unwrap();
            write(
                &join(&skill_dir, "SKILL.md"),
                "---
name: browser-tools
description: Browser tools
---
Skill content here.",
            );
            write(&join(&skill_dir, "EFFICIENCY.md"), "No frontmatter here");

            let LoadSkillsResult {
                skills,
                diagnostics,
            } = app_skills(&f);

            assert!(skills.iter().any(|s| s.name == "browser-tools"));
            assert!(!diagnostics.iter().any(|d| {
                d.path
                    .as_deref()
                    .is_some_and(|path| path.ends_with("EFFICIENCY.md"))
            }));
        }

        // skip: should discover prompts from agentDir: out-of-scope: prompt templates; the app loads none
        // skip: should report invalid prompt frontmatter while loading valid siblings: out-of-scope: prompt templates; the app loads none
        // skip: should prefer project resources over user on name collisions: out-of-scope: DefaultResourceLoader precedence; the app's loadSkills with includeDefaults keeps the user skill, and the app loads no prompts or themes
        /// Rust-only, for the skip above: the app's `loadSkills` with `includeDefaults: true` loads `<agentDir>/skills`
        /// before `<cwd>/.pi/skills`, so on a name collision it keeps the user skill, where `reload()` keeps the
        /// project one. Uses the skill files of the skipped case.
        #[test]
        fn app_load_skills_keeps_user_skill_on_name_collision() {
            let f = setup();
            let user_skill_dir = join(&join(&f.agent_dir, "skills"), "collision-skill");
            let project_skill_dir = join(&join(&join(&f.cwd, ".pi"), "skills"), "collision-skill");
            fs::create_dir_all(&user_skill_dir).unwrap();
            fs::create_dir_all(&project_skill_dir).unwrap();
            let user_skill_path = join(&user_skill_dir, "SKILL.md");
            let project_skill_path = join(&project_skill_dir, "SKILL.md");
            write(
                &user_skill_path,
                "---
name: collision-skill
description: user
---
User skill",
            );
            write(
                &project_skill_path,
                "---
name: collision-skill
description: project
---
Project skill",
            );

            let LoadSkillsResult {
                skills,
                diagnostics,
            } = app_skills(&f);

            let collision_skills: Vec<_> = skills
                .iter()
                .filter(|s| s.name == "collision-skill")
                .collect();
            assert_eq!(collision_skills.len(), 1);
            assert_eq!(collision_skills[0].file_path, user_skill_path);
            assert_eq!(collision_skills[0].description, "user");
            assert_eq!(
                diagnostics,
                [ResourceDiagnostic {
                    r#type: ResourceDiagnosticType::Collision,
                    message: "name \"collision-skill\" collision".to_owned(),
                    path: Some(project_skill_path.clone()),
                    collision: Some(ResourceCollision {
                        resource_type: ResourceType::Skill,
                        name: "collision-skill".to_owned(),
                        winner_path: user_skill_path.clone(),
                        loser_path: project_skill_path.clone(),
                        winner_source: None,
                        loser_source: None,
                    }),
                }]
            );
        }

        // skip: should load symlinked user and project extensions once: out-of-scope: extension and package loading; the app loads pi-durable extensions and never constructs a DefaultResourceLoader
        // skip: should load user extensions before trust and reuse them after trust resolves: out-of-scope: extension and package loading; the app loads pi-durable extensions and never constructs a DefaultResourceLoader
        // skip: should keep both extensions loaded when command names collide: out-of-scope: extension and package loading; the app loads pi-durable extensions and never constructs a DefaultResourceLoader
        // skip: should honor overrides for auto-discovered resources: out-of-scope: settings overrides that start with - are applied by the package manager; the app's loadSkills takes skill paths as plain paths

        #[test]
        fn should_discover_agents_md_context_files() {
            let f = setup();
            write(
                &join(&f.cwd, "AGENTS.md"),
                "# Project Guidelines\n\nBe helpful.",
            );

            let agents_files = agents_files(&f.cwd, &f.agent_dir);

            assert!(agents_files.iter().any(|f| f.path.contains("AGENTS.md")));
        }

        #[test]
        fn should_prefer_agents_override_md_within_each_directory_while_preserving_ancestor_layering()
         {
            let f = setup();
            let nested_cwd = join(&f.cwd, "service");
            fs::create_dir(&nested_cwd).unwrap();
            write(&join(&f.agent_dir, "AGENTS.md"), "global instructions");
            write(&join(&f.agent_dir, "AGENTS.override.md"), "global override");
            write(&join(&f.cwd, "AGENTS.md"), "project instructions");
            write(&join(&nested_cwd, "AGENTS.md"), "service instructions");
            write(&join(&nested_cwd, "AGENTS.override.md"), "service override");

            let agents_files = agents_files(&nested_cwd, &f.agent_dir);

            let file = |path: String, content: &str| ContextFile {
                path,
                content: content.to_owned(),
            };
            assert_eq!(
                agents_files,
                [
                    file(join(&f.agent_dir, "AGENTS.override.md"), "global override"),
                    file(join(&f.cwd, "AGENTS.md"), "project instructions"),
                    file(join(&nested_cwd, "AGENTS.override.md"), "service override"),
                ]
            );
        }

        #[test]
        fn should_ignore_context_file_candidates_that_are_directories() {
            let f = setup();
            fs::create_dir(join(&f.cwd, "AGENTS.override.md")).unwrap();
            fs::create_dir(join(&f.cwd, "AGENTS.md")).unwrap();
            write(&join(&f.cwd, "CLAUDE.md"), "Fallback instructions");
            take_console_errors();

            let agents_files = agents_files(&f.cwd, &f.agent_dir);

            assert!(agents_files.contains(&ContextFile {
                path: join(&f.cwd, "CLAUDE.md"),
                content: "Fallback instructions".to_owned(),
            }));
            let console_errors = take_console_errors();
            let agents_md = join(&f.cwd, "AGENTS.md");
            let agents_override_md = join(&f.cwd, "AGENTS.override.md");
            assert!(
                !console_errors
                    .iter()
                    .any(|message| message.contains(&agents_md))
            );
            assert!(
                !console_errors
                    .iter()
                    .any(|message| message.contains(&agents_override_md))
            );
        }

        // skip: should skip context file discovery when noContextFiles is true: out-of-scope: noContextFiles is a DefaultResourceLoader option; the app always calls loadProjectContextFiles
        // skip: should discover SYSTEM.md from cwd/.pi: out-of-scope: the app reads SYSTEM.md and APPEND_SYSTEM.md itself (server/src/agent.ts, piSetupExtension)
        // skip: should skip project resources that require trust when project is not trusted: out-of-scope: project trust gating is DefaultResourceLoader's; the app's loadSkills and loadProjectContextFiles take no trust setting
        // skip: should discover APPEND_SYSTEM.md: out-of-scope: the app reads SYSTEM.md and APPEND_SYSTEM.md itself (server/src/agent.ts, piSetupExtension)
    }

    // system prompt sources
    // skip: exposes discovered project SYSTEM.md as the system prompt source: out-of-scope: the app reads SYSTEM.md and APPEND_SYSTEM.md itself (server/src/agent.ts, piSetupExtension)
    // skip: exposes discovered global SYSTEM.md as the system prompt source: out-of-scope: the app reads SYSTEM.md and APPEND_SYSTEM.md itself (server/src/agent.ts, piSetupExtension)
    // skip: does not expose literal system prompt text as a source: out-of-scope: the app reads SYSTEM.md and APPEND_SYSTEM.md itself (server/src/agent.ts, piSetupExtension)
    // skip: exposes file-backed system prompt options as a source: out-of-scope: the app reads SYSTEM.md and APPEND_SYSTEM.md itself (server/src/agent.ts, piSetupExtension)
    // skip: exposes discovered APPEND_SYSTEM.md as an append system prompt source: out-of-scope: the app reads SYSTEM.md and APPEND_SYSTEM.md itself (server/src/agent.ts, piSetupExtension)
    // skip: does not expose literal append system prompt text as a source: out-of-scope: the app reads SYSTEM.md and APPEND_SYSTEM.md itself (server/src/agent.ts, piSetupExtension)
    // skip: only exposes file-backed append system prompt options as sources: out-of-scope: the app reads SYSTEM.md and APPEND_SYSTEM.md itself (server/src/agent.ts, piSetupExtension)
    // extendResources
    // skip: should load skills and prompts with extension metadata: out-of-scope: resources that extensions and packages provide; the app loads pi-durable extensions and never constructs a DefaultResourceLoader
    // skip: should load extension resources returned as file URLs: out-of-scope: resources that extensions and packages provide; the app loads pi-durable extensions and never constructs a DefaultResourceLoader
    // skip: should keep package metadata for skills, prompts, and themes: out-of-scope: resources that extensions and packages provide; the app loads pi-durable extensions and never constructs a DefaultResourceLoader
    // noSkills option
    // skip: should skip skill discovery when noSkills is true: out-of-scope: noSkills is a DefaultResourceLoader option; the app always loads skills with includeDefaults
    // skip: should still load additional skill paths when noSkills is true: out-of-scope: noSkills and additionalSkillPaths are DefaultResourceLoader options; the app passes settings skill paths to loadSkills
    // override functions
    // skip: should apply skillsOverride: out-of-scope: skillsOverride is a DefaultResourceLoader option; the app never constructs a DefaultResourceLoader
    // skip: should apply systemPromptOverride: out-of-scope: systemPromptOverride is a DefaultResourceLoader option; the app reads SYSTEM.md itself
    // extension conflict detection
    // skip: should detect tool conflicts between extensions: out-of-scope: extension and package loading; the app loads pi-durable extensions and never constructs a DefaultResourceLoader
    // skip: should prefer explicit CLI extensions over discovered extensions when commands and tools conflict: out-of-scope: extension and package loading; the app loads pi-durable extensions and never constructs a DefaultResourceLoader
    // skip: should leave out replaceable extensions whose names another extension registers: out-of-scope: extension and package loading; the app loads pi-durable extensions and never constructs a DefaultResourceLoader
    // skip: should skip built-in extensions disabled in settings: out-of-scope: extension and package loading; the app loads pi-durable extensions and never constructs a DefaultResourceLoader
    // skip: should skip disabledBuiltinExtensions even when settings or -e enable them: out-of-scope: extension and package loading; the app loads pi-durable extensions and never constructs a DefaultResourceLoader
    // skip: should load built-in extensions after file extensions with and without trust resolution: out-of-scope: extension and package loading; the app loads pi-durable extensions and never constructs a DefaultResourceLoader
    // skip: should disable built-in extensions with noExtensions unless loaded with -e builtin:<name>: out-of-scope: extension and package loading; the app loads pi-durable extensions and never constructs a DefaultResourceLoader
    // skip: should apply project built-in extension overrides after trust resolves: out-of-scope: extension and package loading; the app loads pi-durable extensions and never constructs a DefaultResourceLoader

    mod loadprojectcontextfiles_nested_worktree_dedup {
        use super::*;

        // Builds a linked-worktree skeleton (no git binary needed): the main repo's
        // `.git/worktrees/<name>/` holds `HEAD` plus a `commondir` pointing back at the
        // main `.git`, and the worktree's working tree carries a `.git` *file* whose
        // `gitdir:` resolves to it.
        fn link_worktree(main_dir: &str, worktree_dir: &str, name: &str) {
            let git_dir = join(&join(&join(main_dir, ".git"), "worktrees"), name);
            fs::create_dir_all(&git_dir).unwrap();
            // The main repo's own `.git` is a real git dir with a HEAD, as git writes it.
            write(
                &join(&join(main_dir, ".git"), "HEAD"),
                "ref: refs/heads/main\n",
            );
            write(&join(&git_dir, "HEAD"), "ref: refs/heads/feat\n");
            // commondir is relative to the worktree gitdir and points at the main .git.
            write(&join(&git_dir, "commondir"), "../..");
            write(&join(worktree_dir, ".git"), &format!("gitdir: {git_dir}\n"));
        }

        struct NestedWorktree {
            outer: String,
            main: String,
            worktree: String,
            worktree_src: String,
        }

        // Main repo at <tempDir>/outer/main with a linked worktree at main/worktrees/feat.
        // Each case writes only the AGENTS.md files it needs.
        fn setup_nested_worktree(f: &Fixture) -> NestedWorktree {
            let outer = join(&f.temp_dir, "outer");
            let main = join(&outer, "main");
            let worktree = join(&join(&main, "worktrees"), "feat");
            let worktree_src = join(&worktree, "src");
            fs::create_dir_all(&worktree_src).unwrap();
            link_worktree(&main, &worktree, "feat");
            NestedWorktree {
                outer,
                main,
                worktree,
                worktree_src,
            }
        }

        fn load(cwd: &str, agent_dir: &str) -> Vec<ContextFile> {
            load_project_context_files(&LoadProjectContextFilesOptions {
                cwd: cwd.to_owned(),
                agent_dir: agent_dir.to_owned(),
            })
            .unwrap()
        }

        fn contents(files: &[ContextFile]) -> Vec<&str> {
            files.iter().map(|f| f.content.as_str()).collect()
        }

        fn paths(files: &[ContextFile]) -> Vec<&str> {
            files.iter().map(|f| f.path.as_str()).collect()
        }

        #[test]
        fn should_skip_the_main_repo_s_duplicate_when_the_worktree_root_has_its_own_context() {
            let f = setup();
            let NestedWorktree {
                main,
                worktree,
                worktree_src,
                ..
            } = setup_nested_worktree(&f);
            write(&join(&main, "AGENTS.md"), "main repo instructions");
            write(&join(&worktree, "AGENTS.md"), "worktree instructions");

            let files = load(&worktree_src, &f.agent_dir);

            assert_eq!(contents(&files), ["worktree instructions"]);
        }

        // https://github.com/earendil-works/pi/issues/10681
        #[test]
        fn should_load_the_worktree_s_context_once_when_it_symlinks_to_the_main_repo_s_file() {
            let f = setup();
            let NestedWorktree {
                main,
                worktree,
                worktree_src,
                ..
            } = setup_nested_worktree(&f);
            write(&join(&main, "AGENTS.md"), "main repo instructions");
            symlink(join(&main, "AGENTS.md"), join(&worktree, "AGENTS.md")).unwrap();

            let files = load(&worktree_src, &f.agent_dir);

            assert_eq!(paths(&files), [join(&worktree, "AGENTS.md")]);
        }

        #[test]
        fn should_skip_the_main_repo_s_duplicate_when_the_main_repo_s_file_is_a_symlink() {
            let f = setup();
            let NestedWorktree {
                outer,
                main,
                worktree,
                worktree_src,
            } = setup_nested_worktree(&f);
            let shared = join(&outer, "shared-agents.md");
            write(&shared, "shared instructions");
            symlink(&shared, join(&main, "AGENTS.md")).unwrap();
            symlink(&shared, join(&worktree, "AGENTS.md")).unwrap();

            let files = load(&worktree_src, &f.agent_dir);

            assert_eq!(paths(&files), [join(&worktree, "AGENTS.md")]);
        }

        #[test]
        fn should_still_inherit_the_main_repo_s_context_when_the_worktree_root_has_none() {
            let f = setup();
            let NestedWorktree {
                main, worktree_src, ..
            } = setup_nested_worktree(&f);
            write(&join(&main, "AGENTS.md"), "main repo instructions");

            let files = load(&worktree_src, &f.agent_dir);

            assert_eq!(contents(&files), ["main repo instructions"]);
        }

        #[test]
        fn should_only_skip_the_same_filename_not_a_differently_named_context_file() {
            // The repo tracks CLAUDE.md; the worktree adds an AGENTS.md, which
            // loadContextFileFromDir prefers. The main repo's CLAUDE.md is nobody's
            // duplicate, so dropping it would lose its content entirely.
            let f = setup();
            let NestedWorktree {
                main,
                worktree,
                worktree_src,
                ..
            } = setup_nested_worktree(&f);
            write(&join(&main, "CLAUDE.md"), "main repo instructions");
            write(&join(&worktree, "AGENTS.md"), "worktree instructions");

            let files = load(&worktree_src, &f.agent_dir);

            assert_eq!(
                contents(&files),
                ["main repo instructions", "worktree instructions"]
            );
        }

        #[test]
        fn should_not_skip_the_container_s_context_in_a_bare_layout_proj_bare_proj_main() {
            // `git clone --bare proj/.bare` + `git worktree add ../main` makes commondir
            // `../..`, so dirname(commonGitDir) is `proj` - a plain directory that tracks
            // nothing. Its AGENTS.md is not a duplicate of the worktree's. Layout below
            // matches what real git writes for this setup.
            let f = setup();
            let proj = join(&f.temp_dir, "proj");
            let bare = join(&proj, ".bare");
            let worktree = join(&proj, "main");
            let worktree_git_dir = join(&join(&bare, "worktrees"), "main");
            fs::create_dir_all(&worktree_git_dir).unwrap();
            fs::create_dir_all(&worktree).unwrap();
            write(&join(&bare, "HEAD"), "ref: refs/heads/main\n");
            write(&join(&worktree_git_dir, "HEAD"), "ref: refs/heads/main\n");
            write(&join(&worktree_git_dir, "commondir"), "../..");
            write(
                &join(&worktree, ".git"),
                &format!("gitdir: {worktree_git_dir}\n"),
            );
            write(&join(&proj, "AGENTS.md"), "container instructions");
            write(&join(&worktree, "AGENTS.md"), "worktree instructions");

            let files = load(&worktree, &f.agent_dir);

            assert_eq!(
                contents(&files),
                ["container instructions", "worktree instructions"]
            );
        }

        #[test]
        fn should_keep_loading_ancestors_above_the_main_repo() {
            let f = setup();
            let NestedWorktree {
                outer,
                main,
                worktree,
                worktree_src,
            } = setup_nested_worktree(&f);
            write(&join(&outer, "AGENTS.md"), "outer instructions");
            write(&join(&main, "AGENTS.md"), "main repo instructions");
            write(&join(&worktree, "AGENTS.md"), "worktree instructions");

            let files = load(&worktree_src, &f.agent_dir);

            // Only the main repo root's duplicate is dropped; the unrelated dir above it stays.
            assert_eq!(
                contents(&files),
                ["outer instructions", "worktree instructions"]
            );
        }

        #[test]
        fn should_not_skip_anything_for_a_sibling_worktree_main_repo_is_not_an_ancestor() {
            // git worktree add ../feat puts the worktree beside the main repo, so no
            // duplicate is ever encountered and ancestors above it are unrelated.
            let f = setup();
            let outer = join(&f.temp_dir, "outer");
            let main = join(&outer, "main");
            let sib = join(&outer, "sib-feat");
            let sib_src = join(&sib, "src");
            fs::create_dir_all(&sib_src).unwrap();
            fs::create_dir_all(&main).unwrap();
            write(&join(&outer, "AGENTS.md"), "outer instructions");
            write(&join(&sib, "AGENTS.md"), "sibling worktree instructions");
            link_worktree(&main, &sib, "sib");

            let files = load(&sib_src, &f.agent_dir);

            assert_eq!(
                contents(&files),
                ["outer instructions", "sibling worktree instructions"]
            );
        }

        #[test]
        fn should_not_skip_the_superproject_s_context_from_inside_a_submodule() {
            // A submodule's `.git` file is also `gitdir:`-style, but its gitdir has no
            // commondir, so it resolves under `.git/modules` - never an ancestor of cwd.
            let f = setup();
            let sup = join(&f.temp_dir, "super");
            let sub = join(&join(&sup, "vendor"), "lib");
            let sub_src = join(&sub, "src");
            fs::create_dir_all(&sub_src).unwrap();
            write(&join(&sup, "AGENTS.md"), "superproject instructions");
            write(&join(&sub, "AGENTS.md"), "submodule instructions");
            let sub_git_dir = join(
                &join(&join(&join(&sup, ".git"), "modules"), "vendor"),
                "lib",
            );
            fs::create_dir_all(&sub_git_dir).unwrap();
            write(&join(&sub_git_dir, "HEAD"), "ref: refs/heads/main\n");
            write(&join(&sub, ".git"), &format!("gitdir: {sub_git_dir}\n"));

            let files = load(&sub_src, &f.agent_dir);

            assert_eq!(
                contents(&files),
                ["superproject instructions", "submodule instructions"]
            );
        }

        #[test]
        fn should_keep_climbing_past_an_ordinary_repo_root() {
            let f = setup();
            let outer = join(&f.temp_dir, "outer");
            let repo = join(&outer, "repo");
            let leaf = join(&repo, "src");
            fs::create_dir_all(&leaf).unwrap();
            fs::create_dir_all(join(&repo, ".git")).unwrap();
            write(
                &join(&join(&repo, ".git"), "HEAD"),
                "ref: refs/heads/main\n",
            );
            write(&join(&outer, "AGENTS.md"), "outer instructions");
            write(&join(&repo, "AGENTS.md"), "repo instructions");
            write(&join(&leaf, "AGENTS.md"), "leaf instructions");

            let files = load(&leaf, &f.agent_dir);

            assert_eq!(
                contents(&files),
                [
                    "outer instructions",
                    "repo instructions",
                    "leaf instructions"
                ]
            );
        }

        #[test]
        fn should_climb_normally_when_the_gitdir_target_does_not_exist() {
            let f = setup();
            let repo = join(&f.temp_dir, "corrupt");
            let src = join(&repo, "src");
            fs::create_dir_all(&src).unwrap();
            write(
                &join(&repo, ".git"),
                "gitdir: /nonexistent/path/worktrees/feat\n",
            );
            write(&join(&repo, "AGENTS.md"), "repo instructions");
            write(&join(&src, "AGENTS.md"), "src instructions");

            let files = load(&src, &f.agent_dir);

            assert_eq!(contents(&files), ["repo instructions", "src instructions"]);
        }
    }
}
