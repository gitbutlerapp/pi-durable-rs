//! Port of packages/durable/src/codemode/index.ts at upstream 0b251093e.

pub mod codemode;
pub mod describe;
pub mod models;
pub mod output;

pub use codemode::{
    CODEMODE_MODULE_VERSION, CODEMODE_STORE_DOC, CODEMODE_TOOL_NAME, CodemodeGlobal,
    CodemodeNestedCall, CodemodeToolDetails, CodemodeToolInput, CodemodeToolOptions,
    create_codemode_extension, create_codemode_tool,
};
pub use describe::{DEFAULT_CODEMODE_INLINE_BUDGET, namespaces_of};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_extension_brings_the_tool_and_the_model_tools() {
        let sandbox = pi_codemode::CodemodeSandbox::new(Default::default()).unwrap();
        let extension =
            create_codemode_extension(CodemodeToolOptions::new(std::sync::Arc::new(sandbox)));
        let names: Vec<&str> = extension
            .tools
            .iter()
            .flatten()
            .map(|tool| tool.name.as_str())
            .collect();
        assert_eq!(
            names,
            vec![
                CODEMODE_TOOL_NAME,
                "pi.codemode.models.classify",
                "pi.codemode.models.generateImages"
            ]
        );
        assert_eq!(extension.sections.as_ref().map(Vec::len), Some(1));
        assert_eq!(DEFAULT_CODEMODE_INLINE_BUDGET, 3000.0);
    }
}
