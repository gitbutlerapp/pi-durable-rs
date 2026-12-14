use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};

use indexmap::IndexMap;
use parking_lot::{Mutex, MutexGuard};
use pi_durable_rs_chord::json::TypeError;
use pi_durable_rs_chord::watch::PlainError;
use pi_durable_rs_js::AbortReason;
use regex::Regex;

use crate::harness::agent::INSTRUCTIONS_KEY;
use crate::harness::compaction::COMPACTION_TASK;
use crate::harness::generation::GENERATION_TASK;
use crate::harness::tool::TOOL_TASK;
use crate::harness::types::{
    AnyTask, AsToolRegistration, Extension, ExtensionSection, ExtensionTool, Registry,
    RegistryListener, RegistryReader, RegistrySnapshot, ToolRegistration, Unsubscribe,
};

/// Built-in task definitions every registry holds; they are not an extension and cannot be removed or replaced.
pub static BUILTIN_TASKS: LazyLock<Vec<AnyTask>> = LazyLock::new(|| {
    vec![
        AnyTask::new(GENERATION_TASK.clone()),
        AnyTask::new(TOOL_TASK.clone()),
        AnyTask::new(COMPACTION_TASK.clone()),
    ]
});

fn error(message: String) -> AbortReason {
    AbortReason::error(PlainError { message })
}

/// Immutable published registry state.
struct RegistryState<T: AsToolRegistration> {
    extensions: Vec<Arc<Extension<T>>>,
    by_name: HashMap<String, Arc<Extension<T>>>,
    tasks: IndexMap<String, AnyTask>,
}

impl<T: AsToolRegistration> RegistryState<T> {
    fn new(extensions: Vec<Arc<Extension<T>>>) -> Result<Self, AbortReason> {
        let by_name = extensions
            .iter()
            .map(|extension| (extension.name.clone(), extension.clone()))
            .collect();
        let mut tasks = IndexMap::new();
        for task in BUILTIN_TASKS.iter() {
            tasks.insert(task.name().to_string(), task.clone());
        }
        for extension in &extensions {
            for task in extension.tasks.iter().flatten() {
                let name = task.name();
                if tasks.contains_key(name) {
                    return Err(error(format!(
                        "Task {name} of extension {} is already installed",
                        extension.name
                    )));
                }
                tasks.insert(name.to_string(), task.clone());
            }
        }
        Ok(Self {
            extensions,
            by_name,
            tasks,
        })
    }
}

impl<T: AsToolRegistration> RegistrySnapshot<T> for RegistryState<T> {
    fn installed(&self) -> Vec<Arc<Extension<T>>> {
        self.extensions.clone()
    }

    fn extension(&self, name: &str) -> Option<Arc<Extension<T>>> {
        self.by_name.get(name).cloned()
    }

    fn tools(&self) -> Vec<ExtensionTool<T>> {
        self.extensions
            .iter()
            .flat_map(|extension| {
                extension.tools.iter().flatten().map(|tool| ExtensionTool {
                    extension: extension.clone(),
                    tool: tool.clone(),
                })
            })
            .collect()
    }

    fn sections(&self) -> Vec<ExtensionSection<T>> {
        self.extensions
            .iter()
            .flat_map(|extension| {
                extension
                    .sections
                    .iter()
                    .flatten()
                    .map(|section| ExtensionSection {
                        extension: extension.clone(),
                        section: section.clone(),
                    })
            })
            .collect()
    }

    fn tasks(&self) -> Vec<AnyTask> {
        self.tasks.values().cloned().collect()
    }

    fn task(&self, name: &str) -> Option<AnyTask> {
        self.tasks.get(name).cloned()
    }
}

struct Listeners {
    next: u64,
    listeners: IndexMap<u64, RegistryListener>,
}

struct RegistryImpl<T: AsToolRegistration> {
    current: Mutex<Arc<RegistryState<T>>>,
    listeners: Arc<Mutex<Listeners>>,
}

impl<T: AsToolRegistration> RegistryImpl<T> {
    /// Build and validate the next state, which fails on a task name collision, then publish it synchronously.
    /// `current` is the lock the caller read the extensions under: holding it from the read to the store keeps a
    /// concurrent install or uninstall from building on the same old list and dropping this change. Listeners run
    /// after it is released, so they can read a snapshot or change the registry.
    fn publish(
        &self,
        mut current: MutexGuard<'_, Arc<RegistryState<T>>>,
        extensions: Vec<Arc<Extension<T>>>,
    ) -> Result<(), AbortReason> {
        *current = Arc::new(RegistryState::new(extensions)?);
        drop(current);
        let listeners: Vec<RegistryListener> =
            self.listeners.lock().listeners.values().cloned().collect();
        for listener in listeners {
            listener();
        }
        Ok(())
    }
}

impl<T: AsToolRegistration> RegistryReader<T> for RegistryImpl<T> {
    fn snapshot(&self) -> Arc<dyn RegistrySnapshot<T>> {
        self.current.lock().clone()
    }

    fn subscribe(&self, listener: RegistryListener) -> Unsubscribe {
        let id = {
            let mut listeners = self.listeners.lock();
            let id = listeners.next;
            listeners.next += 1;
            listeners.listeners.insert(id, listener);
            id
        };
        let listeners = Arc::downgrade(&self.listeners);
        Arc::new(move || {
            if let Some(listeners) = listeners.upgrade() {
                listeners.lock().listeners.shift_remove(&id);
            }
            Ok(())
        })
    }
}

impl<T: AsToolRegistration> Registry<T> for RegistryImpl<T> {
    fn install(&self, extension: Arc<Extension<T>>) -> Result<(), AbortReason> {
        validate_extension(&extension)?;
        let guard = self.current.lock();
        let current = guard.extensions.clone();
        let index = current
            .iter()
            .position(|installed| installed.name == extension.name);
        let next = match index {
            None => {
                let mut next = current;
                next.push(extension);
                next
            }
            Some(index) => {
                let mut next = current;
                next[index] = extension;
                next
            }
        };
        self.publish(guard, next)
    }

    fn uninstall(&self, extension: &Extension<T>) {
        let guard = self.current.lock();
        let current = guard.extensions.clone();
        if !current
            .iter()
            .any(|installed| installed.name == extension.name)
        {
            return;
        }
        let next = current
            .into_iter()
            .filter(|installed| installed.name != extension.name)
            .collect();
        // Removing an extension cannot add a task name collision.
        self.publish(guard, next)
            .expect("a registry without an extension is valid");
    }
}

/// A tagged section's key: its text goes between `<key>` and `</key>`.
const TAG_KEY_SOURCE: &str = "^[a-z][a-z0-9_-]*$";
static TAG_KEY: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(TAG_KEY_SOURCE).expect("a valid pattern"));

/// Unique tool names and section keys within one extension; section keys non-empty and unreserved, a tagged section's
/// key a valid tag name.
fn validate_extension<T: AsToolRegistration>(extension: &Extension<T>) -> Result<(), AbortReason> {
    let mut tools = HashSet::new();
    for tool in extension.tools.iter().flatten() {
        let name = &tool.registration().name;
        if !tools.insert(name.as_str()) {
            return Err(error(format!(
                "Extension {} has two tools named {name}",
                extension.name
            )));
        }
    }
    let mut sections = HashSet::new();
    for section in extension.sections.iter().flatten() {
        let key = &section.key;
        if key.is_empty() {
            return Err(AbortReason::error(TypeError {
                message: format!(
                    "Extension {} has a section with an empty key",
                    extension.name
                ),
            }));
        }
        // The key of a tagged section is its text's tag; an untagged section's key only names it.
        if section.tag != Some(false) && !TAG_KEY.is_match(key) {
            return Err(AbortReason::error(TypeError {
                message: format!(
                    "Tagged section key {} must match /{TAG_KEY_SOURCE}/",
                    pi_durable_rs_js::stringify(&serde_json::Value::String(key.clone()))
                ),
            }));
        }
        if key == INSTRUCTIONS_KEY {
            return Err(error(format!(
                "Section key {key} is reserved for the agent's instructions"
            )));
        }
        if !sections.insert(key.as_str()) {
            return Err(error(format!(
                "Extension {} has two sections with key {key}",
                extension.name
            )));
        }
    }
    Ok(())
}

/// Create an application-owned registry holding only the built-in tasks.
pub fn create_registry<T: AsToolRegistration>() -> Arc<dyn Registry<T>> {
    Arc::new(RegistryImpl {
        current: Mutex::new(Arc::new(
            RegistryState::new(Vec::new()).expect("the built-in tasks have distinct names"),
        )),
        listeners: Arc::new(Mutex::new(Listeners {
            next: 0,
            listeners: IndexMap::new(),
        })),
    })
}

/// `createRegistry()` with the default tool type.
pub fn create_default_registry() -> Arc<dyn Registry<ToolRegistration>> {
    create_registry()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::FutureExt;
    use pi_durable_rs_chord::json::JsonValue;
    use pretty_assertions::assert_eq;

    use super::*;
    use crate::harness::types::{PromptSection, ToolReturn};
    use crate::tasks::define_task;
    use crate::types::{Task, TaskDefinition};

    fn tool(name: &str) -> ToolRegistration {
        ToolRegistration {
            name: name.into(),
            description: String::new(),
            parameters: serde_json::json!({ "type": "object" }),
            constrained_sampling: None,
            namespace: None,
            replay: None,
            execution_mode: None,
            prepare_arguments: None,
            structured_output_schema: None,
            subject: None,
            callers: None,
            deferred: false,
            output_limits: None,
            execute: Arc::new(|_, _, _| {
                async { Ok(ToolReturn::Result(Default::default())) }.boxed()
            }),
            cancel: None,
        }
    }

    fn section(key: &str) -> PromptSection {
        PromptSection {
            key: key.into(),
            render: Arc::new(|_, _| async { Ok(None) }.boxed()),
            tag: None,
        }
    }

    fn task(name: &str) -> Task<JsonValue, JsonValue, JsonValue, ()> {
        define_task(TaskDefinition {
            name: name.into(),
            version: 1,
            initial: Arc::new(|_| Ok(serde_json::json!({ "phase": "run" }))),
            phases: IndexMap::new(),
            abort: Arc::new(|_, _, _| async { Ok(()) }.boxed()),
            migrate: None,
            hooks: None,
        })
        .unwrap()
    }

    fn message(error: AbortReason) -> String {
        error.to_string()
    }

    #[test]
    fn holds_the_built_in_tasks() {
        let registry = create_default_registry();
        let snapshot = registry.snapshot();
        let names: Vec<String> = snapshot
            .tasks()
            .iter()
            .map(|task| task.name().to_string())
            .collect();
        assert_eq!(names, ["pi.generation", "pi.tool", "pi.compaction"]);
        assert!(snapshot.installed().is_empty());
        assert!(snapshot.task("pi.tool").unwrap().same(&BUILTIN_TASKS[1]));
    }

    #[test]
    fn installs_in_place_uninstalls_by_name_and_publishes() {
        let registry = create_default_registry();
        let published = Arc::new(AtomicUsize::new(0));
        let counter = published.clone();
        let detach = registry.subscribe(Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        }));
        let mut a = Extension::new("a");
        a.tools = Some(vec![tool("one")]);
        registry.install(Arc::new(a)).unwrap();
        registry.install(Arc::new(Extension::new("b"))).unwrap();
        let mut replacement = Extension::new("a");
        replacement.tools = Some(vec![tool("two")]);
        replacement.tasks = Some(vec![AnyTask::new(task("app.job"))]);
        registry.install(Arc::new(replacement)).unwrap();
        let snapshot = registry.snapshot();
        let installed: Vec<String> = snapshot
            .installed()
            .iter()
            .map(|e| e.name.clone())
            .collect();
        assert_eq!(installed, ["a", "b"]);
        let tools: Vec<String> = snapshot
            .tools()
            .iter()
            .map(|t| t.tool.name.clone())
            .collect();
        assert_eq!(tools, ["two"]);
        assert!(snapshot.task("app.job").is_some());
        registry.uninstall(&Extension::new("a"));
        registry.uninstall(&Extension::new("missing"));
        assert_eq!(published.load(Ordering::SeqCst), 4);
        assert!(registry.snapshot().task("app.job").is_none());
        detach().unwrap();
        registry.install(Arc::new(Extension::new("c"))).unwrap();
        assert_eq!(published.load(Ordering::SeqCst), 4);
    }

    #[test]
    fn rejects_invalid_extensions() {
        let registry = create_default_registry();
        let mut tools = Extension::new("x");
        tools.tools = Some(vec![tool("t"), tool("t")]);
        assert_eq!(
            message(registry.install(Arc::new(tools)).unwrap_err()),
            "Extension x has two tools named t"
        );
        let mut bad = Extension::new("x");
        bad.sections = Some(vec![section("Bad")]);
        let error = registry.install(Arc::new(bad)).unwrap_err();
        assert!(error.downcast_ref::<TypeError>().is_some());
        assert_eq!(
            message(error),
            "Tagged section key \"Bad\" must match /^[a-z][a-z0-9_-]*$/"
        );
        let mut empty = Extension::new("x");
        empty.sections = Some(vec![PromptSection {
            tag: Some(false),
            ..section("")
        }]);
        let error = registry.install(Arc::new(empty)).unwrap_err();
        assert!(error.downcast_ref::<TypeError>().is_some());
        assert_eq!(
            message(error),
            "Extension x has a section with an empty key"
        );
        let mut reserved = Extension::new("x");
        reserved.sections = Some(vec![section("instructions")]);
        assert_eq!(
            message(registry.install(Arc::new(reserved)).unwrap_err()),
            "Section key instructions is reserved for the agent's instructions"
        );
        let mut twice = Extension::new("x");
        twice.sections = Some(vec![section("notes"), section("notes")]);
        assert_eq!(
            message(registry.install(Arc::new(twice)).unwrap_err()),
            "Extension x has two sections with key notes"
        );
        let mut collision = Extension::new("x");
        collision.tasks = Some(vec![AnyTask::new(task("pi.tool"))]);
        assert_eq!(
            message(registry.install(Arc::new(collision)).unwrap_err()),
            "Task pi.tool of extension x is already installed"
        );
        assert!(registry.snapshot().installed().is_empty());
    }

    #[test]
    fn concurrent_installs_and_uninstalls_keep_every_change() {
        let registry = create_default_registry();
        let published = Arc::new(AtomicUsize::new(0));
        let counter = published.clone();
        let _detach = registry.subscribe(Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        }));
        std::thread::scope(|scope| {
            for thread in 0..8 {
                let registry = &registry;
                scope.spawn(move || {
                    for at in 0..50 {
                        registry
                            .install(Arc::new(Extension::new(format!("t{thread}-{at}"))))
                            .unwrap();
                        if at % 2 == 1 {
                            registry.uninstall(&Extension::new(format!("t{thread}-{at}")));
                        }
                    }
                });
            }
        });
        let mut installed: Vec<String> = registry
            .snapshot()
            .installed()
            .iter()
            .map(|extension| extension.name.clone())
            .collect();
        installed.sort();
        let mut expected: Vec<String> = (0..8)
            .flat_map(|thread| (0..50).step_by(2).map(move |at| format!("t{thread}-{at}")))
            .collect();
        expected.sort();
        assert_eq!(installed, expected);
        assert_eq!(published.load(Ordering::SeqCst), 8 * 75);
    }
}
