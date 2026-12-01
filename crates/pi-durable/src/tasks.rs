//! Port of packages/durable/src/tasks.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `defineTask` returns the `TypeError` instead of throwing it.

use std::sync::Arc;

use chord::json::TypeError;

use crate::ids::{Identity, check_identity};
use crate::types::{Task, TaskDefinition};

/// Define an executable task. Register it in the registry so a Harness can run tasks of its kind.
pub fn define_task<I, S, R, H>(
    definition: TaskDefinition<I, S, R, H>,
) -> Result<Task<I, S, R, H>, TypeError> {
    check_identity(Identity::TaskKind, &definition.name)?;
    Ok(Task {
        definition: Arc::new(definition),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::CreatableTask;
    use chord::json::JsonValue;
    use futures::FutureExt;
    use indexmap::IndexMap;

    fn definition(name: &str) -> TaskDefinition<JsonValue, JsonValue, JsonValue, ()> {
        TaskDefinition {
            name: name.to_owned(),
            version: 2,
            initial: Arc::new(|input: &JsonValue| {
                Ok(serde_json::json!({ "phase": "start", "input": input }))
            }),
            phases: IndexMap::new(),
            abort: Arc::new(|_, _, _| async { Ok(()) }.boxed()),
            migrate: None,
            hooks: None,
        }
    }

    #[test]
    fn defines_tasks_with_valid_kinds() {
        let task = define_task(definition("app.job")).unwrap();
        assert_eq!(task.name(), "app.job");
        assert_eq!(task.version(), 2);
        assert_eq!(
            task.initial_json(&serde_json::json!(1)).unwrap(),
            serde_json::json!({ "phase": "start", "input": 1 })
        );
        assert_eq!(
            define_task(definition("a\0")).err().unwrap().message,
            "Task kind \"a\\u0000\" contains a lone surrogate or NUL"
        );
    }
}
