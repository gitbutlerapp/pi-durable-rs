use std::sync::Arc;

use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable_rs::documents::AnyDocToken;
use pi_durable_rs::harness::agent::{agent_hooks, resolve_agent, resolve_settings};
use pi_durable_rs::harness::define::{
    SectionOptions, define_extension, hook, section, wrap_section, wrap_tool,
};
use pi_durable_rs::harness::generation::GENERATION_TASK;
use pi_durable_rs::harness::registry::{BUILTIN_TASKS, create_registry};
use pi_durable_rs::harness::tool::TOOL_TASK;
use pi_durable_rs::harness::types::{
    Agent, AgentState, AnyTask, AsToolRegistration, BeforeToolDecision, Extension,
    ExtensionSelection, GenerationHooks, HarnessSettings, ModelRef, PartialProgressPolicy,
    ProgressPolicy, PromptInput, PromptSection, RegistrySnapshot, RenderSection, ToolHooks,
    ToolRegistration, ToolSelection, YieldHookResult,
};
use pi_durable_rs::tasks::define_task;
use pi_durable_rs::types::{DocArgs, DocumentReader, EntryId, JsonObject, Task, TaskDefinition};
use pi_durable_rs_js::AbortReason;
use serde_json::Value as JsonValue;

use crate::harness_support;
use crate::session_support::{context, message};

#[derive(Clone)]
struct AppTool {
    tool: ToolRegistration,
    snippet: Option<String>,
}

impl AsToolRegistration for AppTool {
    fn registration(&self) -> &ToolRegistration {
        &self.tool
    }

    fn registration_mut(&mut self) -> &mut ToolRegistration {
        &mut self.tool
    }
}

fn tool(name: &str) -> AppTool {
    AppTool {
        tool: harness_support::tool(name, None),
        snippet: None,
    }
}

fn tool_with(name: &str, description: Option<&str>, snippet: Option<&str>) -> AppTool {
    let mut each = tool(name);
    if let Some(description) = description {
        each.tool.description = description.to_owned();
    }
    each.snippet = snippet.map(str::to_owned);
    each
}

type NullTask = Task<JsonValue, JsonValue, JsonValue, ()>;

fn task(name: &str, version: u32) -> NullTask {
    let mut phases: IndexMap<String, pi_durable_rs::types::PhaseHandler<_, _, _, ()>> =
        IndexMap::new();
    phases.insert(
        "run".to_owned(),
        Arc::new(|_task, _runtime, _context| async { Ok(()) }.boxed()),
    );
    define_task(TaskDefinition {
        name: name.to_owned(),
        version,
        initial: Arc::new(|_input: &JsonValue| Ok(serde_json::json!({ "phase": "run" }))),
        phases,
        abort: Arc::new(|_task, _runtime, _context| async { Ok(()) }.boxed()),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task")
}

fn extension(name: &str) -> Extension<AppTool> {
    Extension::new(name)
}

fn with_tools(name: &str, tools: Vec<AppTool>) -> Arc<Extension<AppTool>> {
    let mut each = extension(name);
    each.tools = Some(tools);
    Arc::new(define_extension(each))
}

fn with_sections(name: &str, sections: Vec<PromptSection<AppTool>>) -> Arc<Extension<AppTool>> {
    let mut each = extension(name);
    each.sections = Some(sections);
    Arc::new(define_extension(each))
}

fn with_tasks(name: &str, tasks: Vec<AnyTask>) -> Arc<Extension> {
    let mut each = Extension::new(name);
    each.tasks = Some(tasks);
    Arc::new(define_extension(each))
}

fn text(value: &'static str) -> RenderSection<AppTool> {
    Arc::new(move |_, _| async move { Ok(Some(value.to_owned())) }.boxed())
}

fn untagged() -> Option<SectionOptions> {
    Some(SectionOptions { tag: Some(false) })
}

fn extension_names<T: AsToolRegistration>(items: &[Arc<Extension<T>>]) -> Vec<String> {
    items.iter().map(|item| item.name.clone()).collect()
}

fn tool_names<T: AsToolRegistration>(items: &[T]) -> Vec<String> {
    items
        .iter()
        .map(|item| item.registration().name.clone())
        .collect()
}

/// Resolve `state` against `snapshot` and `settings`, collecting reports.
fn resolve(
    state: Option<&AgentState>,
    snapshot: &dyn RegistrySnapshot<AppTool>,
    settings: Option<&HarnessSettings>,
    reports: Option<&Mutex<Vec<AbortReason>>>,
) -> Agent<AppTool> {
    let settings = resolve_settings(settings);
    resolve_agent(state, snapshot, &settings, &|error, _extension| {
        if let Some(reports) = reports {
            reports.lock().push(error);
        }
    })
}

/// Reads no document.
struct NoReads;

impl DocumentReader for NoReads {
    fn snapshot(
        &self,
        _token: &AnyDocToken,
        _args: DocArgs,
        _context: &pi_durable_rs_chord::context::Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        async { Ok(None) }.boxed()
    }

    fn snapshot_as_of(
        &self,
        _token: &AnyDocToken,
        _args: DocArgs,
        _at: EntryId,
        _context: &pi_durable_rs_chord::context::Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        async { Ok(None) }.boxed()
    }
}

async fn rendered(agent: &Agent<AppTool>) -> Vec<(String, Option<String>)> {
    let mut out = Vec::new();
    for item in &agent.sections {
        let input = PromptInput {
            conversation_id: pi_durable_rs::ids::id_from_number(1),
            agent: agent.clone(),
            env: None,
            shown: IndexMap::new(),
            read: Arc::new(NoReads),
        };
        let text = (item.render)(input, context())
            .await
            .expect("the section renders");
        out.push((item.key.clone(), text));
    }
    out
}

fn same_snapshot<T: AsToolRegistration>(
    a: &Arc<dyn RegistrySnapshot<T>>,
    b: &Arc<dyn RegistrySnapshot<T>>,
) -> bool {
    std::ptr::eq(Arc::as_ptr(a).cast::<()>(), Arc::as_ptr(b).cast::<()>())
}

mod registry {
    use super::*;

    #[test]
    fn installs_replaces_in_place_and_uninstalls_extensions_by_name() {
        let registry = create_registry::<AppTool>();
        let listener: Arc<Mutex<Vec<String>>> = Arc::default();
        {
            let listener = listener.clone();
            let reader = registry.clone();
            let _ = registry.subscribe(Arc::new(move || {
                listener
                    .lock()
                    .push(extension_names(&reader.snapshot().installed()).join(","));
            }));
        }
        let a = with_tools("a", vec![tool_with("read", None, Some("Read files"))]);
        let b = with_tools("b", vec![tool("read"), tool("bash")]);
        registry.install(a.clone()).unwrap();
        registry.install(b.clone()).unwrap();
        let before = registry.snapshot();
        // A new object with an installed name replaces it at its position.
        let a2 = with_tools("a", vec![tool("grep")]);
        registry.install(a2.clone()).unwrap();
        assert_eq!(
            extension_names(&registry.snapshot().installed()),
            ["a", "b"]
        );
        assert!(Arc::ptr_eq(
            &registry.snapshot().extension("a").unwrap(),
            &a2
        ));
        assert_eq!(
            registry
                .snapshot()
                .tools()
                .iter()
                .map(|each| format!("{}@{}", each.tool.tool.name, each.extension.name))
                .collect::<Vec<_>>(),
            ["grep@a", "read@b", "bash@b"]
        );
        // Old snapshots stay as they were.
        assert!(Arc::ptr_eq(&before.extension("a").unwrap(), &a));
        assert_eq!(
            before.tools()[0].tool.snippet.as_deref(),
            Some("Read files")
        );
        // Uninstall matches the name, whichever object; a later install appends.
        registry.uninstall(&a);
        registry.uninstall(&a);
        assert_eq!(extension_names(&registry.snapshot().installed()), ["b"]);
        registry.install(a.clone()).unwrap();
        assert_eq!(
            extension_names(&registry.snapshot().installed()),
            ["b", "a"]
        );
        assert_eq!(*listener.lock(), ["a", "a,b", "a,b", "b", "b,a"]);
    }

    #[test]
    fn validates_the_registry_as_it_would_be_after_an_install_and_publishes_nothing_when_invalid() {
        let registry = create_registry::<ToolRegistration>();
        let tasks = with_tasks("tasks", vec![AnyTask::new(task("app.index", 1))]);
        registry.install(tasks).unwrap();
        let published: Arc<Mutex<Vec<u32>>> = Arc::default();
        {
            let published = published.clone();
            let _ = registry.subscribe(Arc::new(move || published.lock().push(1)));
        }
        let before = registry.snapshot();
        let plain = |name: &str| harness_support::tool(name, None);
        let sections = |items: Vec<PromptSection>| {
            let mut each = Extension::new("x");
            each.sections = Some(items);
            Arc::new(define_extension(each))
        };
        let render = |value: &'static str| -> RenderSection<ToolRegistration> {
            Arc::new(move |_, _| async move { Ok(Some(value.to_owned())) }.boxed())
        };
        let invalid: Vec<(Arc<Extension>, &str)> = vec![
            (
                {
                    let mut each = Extension::new("x");
                    each.tools = Some(vec![plain("read"), plain("read")]);
                    Arc::new(define_extension(each))
                },
                "two tools named read",
            ),
            (
                sections(vec![
                    section("a", render("1"), None),
                    section("a", render("2"), None),
                ]),
                "two sections",
            ),
            (
                sections(vec![section("Bad Key", render(""), None)]),
                "must match",
            ),
            (
                sections(vec![section(
                    "",
                    render(""),
                    Some(SectionOptions { tag: Some(false) }),
                )]),
                "empty key",
            ),
            (
                sections(vec![section("instructions", render(""), None)]),
                "reserved",
            ),
            (
                with_tasks("x", vec![AnyTask::new(task("pi.generation", 1))]),
                "already installed",
            ),
            (
                with_tasks("x", vec![AnyTask::new(task("app.index", 1))]),
                "already installed",
            ),
        ];
        for (extension, expected) in invalid {
            let error = registry.install(extension).unwrap_err();
            let text = message(&error);
            assert!(text.contains(expected), "expected {expected:?} in {text:?}");
        }
        assert!(same_snapshot(&registry.snapshot(), &before));
        assert!(published.lock().is_empty());
        // Replacing the extension that holds a task name is valid: the check runs on the state after replacement.
        registry
            .install(with_tasks(
                "tasks",
                vec![AnyTask::new(task("app.index", 2))],
            ))
            .unwrap();
        assert_eq!(
            registry
                .snapshot()
                .task("app.index")
                .map(|task| task.definition.version()),
            Some(2)
        );
    }

    #[test]
    fn takes_any_non_empty_key_for_an_untagged_section() {
        let registry = create_registry::<ToolRegistration>();
        let render: RenderSection<ToolRegistration> =
            Arc::new(|_, _| async { Ok(Some("<file>…</file>".to_owned())) }.boxed());
        let mut files = Extension::new("files");
        files.sections = Some(Vec::from([section(
            "/repo/AGENTS.md",
            render,
            Some(SectionOptions { tag: Some(false) }),
        )]));
        let files = Arc::new(define_extension(files));
        registry.install(files.clone()).unwrap();
        let installed = registry.snapshot().installed();
        assert_eq!(installed.len(), 1);
        assert!(Arc::ptr_eq(&installed[0], &files));
    }

    #[test]
    fn always_holds_the_built_in_tasks_which_are_not_an_extension() {
        let registry = create_registry::<ToolRegistration>();
        assert!(registry.snapshot().installed().is_empty());
        let same = |actual: &[AnyTask], expected: &[&AnyTask]| {
            actual.len() == expected.len() && actual.iter().zip(expected).all(|(a, b)| a.same(b))
        };
        let builtins: Vec<&AnyTask> = BUILTIN_TASKS.iter().collect();
        assert_eq!(builtins[0].name(), GENERATION_TASK.definition.name);
        assert_eq!(builtins[1].name(), TOOL_TASK.definition.name);
        assert_eq!(builtins[2].name(), "pi.compaction");
        assert!(same(&registry.snapshot().tasks(), &builtins));
        let custom = AnyTask::new(task("app.custom", 1));
        registry
            .install(with_tasks("custom", vec![custom.clone()]))
            .unwrap();
        let mut expected = builtins.clone();
        expected.push(&custom);
        assert!(same(&registry.snapshot().tasks(), &expected));
        assert!(
            registry
                .snapshot()
                .task("app.custom")
                .unwrap()
                .same(&custom)
        );
        registry.uninstall(&define_extension(Extension::new("custom")));
        assert!(registry.snapshot().task("app.custom").is_none());
    }
}

mod settings {
    use super::*;

    #[test]
    fn keeps_the_default_of_a_progress_interval_given_as_undefined() {
        let settings = HarnessSettings {
            progress: Some(PartialProgressPolicy {
                partial_interval_ms: None,
                output_interval_ms: Some(250.0),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(
            resolve_settings(Some(&settings)).progress,
            ProgressPolicy {
                partial_interval_ms: 100.0,
                output_interval_ms: 250.0,
                persist_within_ms: 1000.0,
            }
        );
    }
}

mod agent_resolution {
    use super::*;

    struct Fixture {
        read: AppTool,
        bash: AppTool,
        edit: AppTool,
        coding: Arc<Extension<AppTool>>,
        skills: Arc<Extension<AppTool>>,
        snapshot: Arc<dyn RegistrySnapshot<AppTool>>,
    }

    fn fixture() -> Fixture {
        let read = tool("read");
        let bash = tool("bash");
        let edit = tool("edit");
        let coding = {
            let mut each = extension("coding");
            each.tools = Some(vec![read.clone(), bash.clone(), edit.clone()]);
            each.sections = Some(vec![
                section("preamble", text("You code."), untagged()),
                section("cwd", text("/repo"), None),
            ]);
            Arc::new(define_extension(each))
        };
        let skills = with_sections("skills", vec![section("skills", text("S"), None)]);
        let reviewer = with_sections("reviewer", vec![section("role", text("Review."), None)]);
        let registry = create_registry::<AppTool>();
        for each in [coding.clone(), skills.clone(), reviewer] {
            registry.install(each).unwrap();
        }
        let snapshot = registry.snapshot();
        Fixture {
            read,
            bash,
            edit,
            coding,
            skills,
            snapshot,
        }
    }

    fn state(extensions: Option<ExtensionSelection>, tools: Option<ToolSelection>) -> AgentState {
        AgentState {
            extensions,
            tools,
            ..Default::default()
        }
    }

    fn strings(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_owned()).collect()
    }

    /// Settings selecting extensions by these names.
    fn settings_of(names: &[&str]) -> HarnessSettings {
        HarnessSettings {
            extensions: Some(
                names
                    .iter()
                    .map(|name| Arc::new(Extension::new(*name)))
                    .collect(),
            ),
            ..Default::default()
        }
    }

    #[test]
    fn selects_the_default_an_array_or_the_default_edited_by_add_and_remove() {
        let Fixture {
            snapshot, skills, ..
        } = fixture();
        assert_eq!(
            extension_names(&resolve(None, &*snapshot, None, None).extensions),
            ["coding", "skills", "reviewer"]
        );
        let settings = settings_of(&["coding", "skills"]);
        assert_eq!(
            extension_names(
                &resolve(
                    Some(&AgentState::default()),
                    &*snapshot,
                    Some(&settings),
                    None
                )
                .extensions
            ),
            ["coding", "skills"]
        );
        assert_eq!(
            extension_names(
                &resolve(
                    Some(&state(
                        Some(ExtensionSelection::Exactly(strings(&[
                            "reviewer", "coding"
                        ]))),
                        None
                    )),
                    &*snapshot,
                    Some(&settings),
                    None
                )
                .extensions
            ),
            ["reviewer", "coding"]
        );
        // Add appends, remove drops, duplicates keep their first position, uninstalled names are skipped.
        let edited = state(
            Some(ExtensionSelection::Edit {
                add: Some(strings(&["reviewer", "coding", "gone"])),
                remove: Some(strings(&["skills"])),
            }),
            None,
        );
        assert_eq!(
            extension_names(&resolve(Some(&edited), &*snapshot, Some(&settings), None).extensions),
            ["coding", "reviewer"]
        );
        // An old object stands for its name: the installed extension is selected.
        let stale = settings_of(&["skills", "skills"]);
        let selected =
            resolve(Some(&AgentState::default()), &*snapshot, Some(&stale), None).extensions;
        assert_eq!(selected.len(), 1);
        assert!(Arc::ptr_eq(&selected[0], &skills));
    }

    #[test]
    fn skips_uninstalled_names_and_resolves_them_again_once_they_are_installed() {
        let Fixture { coding, skills, .. } = fixture();
        let local = create_registry::<AppTool>();
        local.install(coding).unwrap();
        let state = state(
            Some(ExtensionSelection::Exactly(strings(&["coding", "skills"]))),
            None,
        );
        assert_eq!(
            extension_names(&resolve(Some(&state), &*local.snapshot(), None, None).extensions),
            ["coding"]
        );
        local.install(skills).unwrap();
        assert_eq!(
            extension_names(&resolve(Some(&state), &*local.snapshot(), None, None).extensions),
            ["coding", "skills"]
        );
    }

    #[test]
    fn replaces_same_name_tools_in_place_wraps_the_winner_then_applies_the_filter() {
        let Fixture { coding, bash, .. } = fixture();
        let local = create_registry::<AppTool>();
        let venv_bash = tool_with("bash", Some("venv bash"), None);
        let calls: Arc<Mutex<Vec<String>>> = Arc::default();
        let venv = with_tools("venv", vec![venv_bash]);
        let timing = {
            let mut each = extension("timing");
            let grep_calls = calls.clone();
            each.wraps = Some(vec![
                wrap_tool(&bash, |mut inner: AppTool| {
                    inner.tool.description = format!("{} (timed)", inner.tool.description);
                    Ok(inner)
                }),
                wrap_tool(&bash, |mut inner: AppTool| {
                    inner.tool.description = format!("{} [2]", inner.tool.description);
                    Ok(inner)
                }),
                // No `grep` is selected: the wrapper does nothing and reports nothing.
                wrap_tool(&tool("grep"), move |_| {
                    grep_calls.lock().push("grep".to_owned());
                    Ok(tool("grep"))
                }),
            ]);
            Arc::new(define_extension(each))
        };
        for each in [coding, venv, timing] {
            local.install(each).unwrap();
        }
        let reports = Mutex::new(Vec::new());
        let agent = resolve(None, &*local.snapshot(), None, Some(&reports));
        assert_eq!(
            agent
                .tools
                .iter()
                .map(|each| (each.tool.name.clone(), each.tool.description.clone()))
                .collect::<Vec<_>>(),
            [
                ("read".to_owned(), "read tool".to_owned()),
                ("bash".to_owned(), "venv bash (timed) [2]".to_owned()),
                ("edit".to_owned(), "edit tool".to_owned()),
            ]
        );
        assert!(reports.lock().is_empty());
        assert!(calls.lock().is_empty());

        // An array keeps exactly these names in its order, a repeated name at its first position.
        let filtered = resolve(
            Some(&state(
                None,
                Some(ToolSelection::Exactly(strings(&[
                    "edit", "missing", "read", "edit",
                ]))),
            )),
            &*local.snapshot(),
            None,
            None,
        );
        assert_eq!(tool_names(&filtered.tools), ["edit", "read"]);
        assert_eq!(
            tool_names(
                &resolve(
                    Some(&state(
                        None,
                        Some(ToolSelection::Remove {
                            remove: strings(&["bash"])
                        })
                    )),
                    &*local.snapshot(),
                    None,
                    None
                )
                .tools
            ),
            ["read", "edit"]
        );
    }

    #[test]
    fn drops_a_tool_or_section_whose_wrapper_throws_or_renames_it_and_reports_the_failure() {
        let Fixture {
            coding, read, edit, ..
        } = fixture();
        let local = create_registry::<AppTool>();
        let broken = {
            let mut each = extension("broken");
            each.wraps = Some(vec![
                wrap_tool(&read, |_| Err(thrown("wrapper failed"))),
                wrap_tool(&edit, |mut inner: AppTool| {
                    inner.tool.name = "renamed".to_owned();
                    Ok(inner)
                }),
                wrap_section("cwd", |_| Err(thrown("section wrapper failed"))),
            ]);
            Arc::new(define_extension(each))
        };
        local.install(coding).unwrap();
        local.install(broken).unwrap();
        let reports = Mutex::new(Vec::new());
        let agent = resolve(None, &*local.snapshot(), None, Some(&reports));
        assert_eq!(tool_names(&agent.tools), ["bash"]);
        assert_eq!(
            agent
                .sections
                .iter()
                .map(|each| each.key.clone())
                .collect::<Vec<_>>(),
            ["preamble"]
        );
        assert_eq!(
            reports.lock().iter().map(message).collect::<Vec<_>>(),
            [
                "wrapper failed",
                "Wrapper renamed edit to renamed",
                "section wrapper failed"
            ]
        );
    }

    #[tokio::test]
    async fn orders_sections_by_extension_replaces_same_keys_in_place_and_renders_instructions_last_and_unwrapped()
     {
        let Fixture { coding, skills, .. } = fixture();
        let local = create_registry::<AppTool>();
        let overriding = {
            let mut each = extension("override");
            each.sections = Some(vec![section("preamble", text("You review."), untagged())]);
            each.wraps = Some(vec![
                wrap_section("cwd", |inner: PromptSection<AppTool>| {
                    let render = inner.render.clone();
                    Ok(PromptSection {
                        render: Arc::new(move |input, ctx| {
                            let render = render.clone();
                            async move {
                                let text = render(input, ctx).await?;
                                Ok(Some(format!("{}!", text.unwrap_or_default())))
                            }
                            .boxed()
                        }),
                        ..inner
                    })
                }),
                // Instructions are not wrapped.
                wrap_section("instructions", |_| Err(thrown("never"))),
            ]);
            Arc::new(define_extension(each))
        };
        for each in [coding, skills, overriding] {
            local.install(each).unwrap();
        }
        let reports = Mutex::new(Vec::new());
        let agent = resolve(
            Some(&AgentState {
                instructions: Some("Be terse.".to_owned()),
                ..Default::default()
            }),
            &*local.snapshot(),
            None,
            Some(&reports),
        );
        let some = |key: &str, value: &str| (key.to_owned(), Some(value.to_owned()));
        assert_eq!(
            rendered(&agent).await,
            [
                some("preamble", "You review."),
                some("cwd", "/repo!"),
                some("skills", "S"),
                some("instructions", "Be terse."),
            ]
        );
        assert_eq!(agent.sections.last().unwrap().tag, None);
        assert!(reports.lock().is_empty());
    }

    #[test]
    fn collects_hooks_of_the_selected_extensions_in_extension_order_and_applies_field_defaults() {
        let local = create_registry::<AppTool>();
        let before_tool = || ToolHooks {
            before_tool: Some(Arc::new(|_, _, _| {
                async { Ok(None::<BeforeToolDecision>) }.boxed()
            })),
            ..Default::default()
        };
        let first = hook(&TOOL_TASK, before_tool());
        let second = hook(&TOOL_TASK, before_tool());
        let on_yield = hook(
            &GENERATION_TASK,
            GenerationHooks {
                on_yield: Some(Arc::new(|_, _, _| {
                    async { Ok(None::<YieldHookResult>) }.boxed()
                })),
                ..Default::default()
            },
        );
        let mut a = extension("a");
        a.hooks = Some(vec![first.clone(), on_yield]);
        local.install(Arc::new(define_extension(a))).unwrap();
        let mut b = extension("b");
        b.hooks = Some(vec![second.clone()]);
        local.install(Arc::new(define_extension(b))).unwrap();
        let hooks_of = |agent: &Agent<AppTool>, task: &str| {
            agent_hooks(&agent.extensions, task)
                .into_iter()
                .map(|each| (each.extension, each.handlers))
                .collect::<Vec<_>>()
        };
        let matches =
            |actual: Vec<(String, Arc<dyn std::any::Any + Send + Sync>)>,
             expected: &[(&str, &pi_durable_rs::harness::types::HookRegistration)]| {
                assert_eq!(actual.len(), expected.len());
                for ((name, handlers), (expected_name, registration)) in actual.iter().zip(expected)
                {
                    assert_eq!(name, expected_name);
                    assert!(Arc::ptr_eq(handlers, &registration.handlers));
                }
            };
        matches(
            hooks_of(&resolve(None, &*local.snapshot(), None, None), "pi.tool"),
            &[("a", &first), ("b", &second)],
        );
        matches(
            hooks_of(
                &resolve(
                    Some(&state(
                        Some(ExtensionSelection::Exactly(strings(&["b", "a"]))),
                        None,
                    )),
                    &*local.snapshot(),
                    None,
                    None,
                ),
                "pi.tool",
            ),
            &[("b", &second), ("a", &first)],
        );
        matches(
            hooks_of(
                &resolve(
                    Some(&state(
                        Some(ExtensionSelection::Exactly(strings(&["b"]))),
                        None,
                    )),
                    &*local.snapshot(),
                    None,
                    None,
                ),
                "pi.generation",
            ),
            &[],
        );

        let defaults = resolve(None, &*local.snapshot(), None, None);
        assert_eq!(defaults.model, None);
        assert_eq!(
            defaults.thinking_level,
            pi_durable_rs_ai::types::ModelThinkingLevel::Off
        );
        assert_eq!(defaults.cwd, None);
        let configured = resolve(
            Some(&AgentState {
                model: Some(ModelRef::new("p", "m")),
                thinking_level: Some(pi_durable_rs_ai::types::ModelThinkingLevel::High),
                cwd: Some("/w".to_owned()),
                ..Default::default()
            }),
            &*local.snapshot(),
            None,
            None,
        );
        assert_eq!(configured.model, Some(ModelRef::new("p", "m")));
        assert_eq!(
            configured.thinking_level,
            pi_durable_rs_ai::types::ModelThinkingLevel::High
        );
        assert_eq!(configured.cwd.as_deref(), Some("/w"));
    }
}

/// `new Error(message)` as a wrapper throws it.
fn thrown(message: &str) -> AbortReason {
    AbortReason::error(pi_durable_rs_chord::watch::PlainError {
        message: message.to_owned(),
    })
}
