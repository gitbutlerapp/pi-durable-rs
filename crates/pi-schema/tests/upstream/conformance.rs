//! Port of packages/schema/test/conformance.test.ts at upstream 0b251093e.
//!
//! The official JSON-Schema-Test-Suite, drafts 2020-12 and 7: every test, including optional and format tests.
//! A test listed in KNOWN_FAILURES must fail; when one starts passing, remove it from the list.
//!
//! Upstream builds a vitest case per suite test, two each: the check and "(errors agree with check)". libtest
//! cannot add tests at run time, so each Rust test is one suite file, upstream's `describe(file.name)`: it runs both
//! cases of every test in the file and fails with the full title (`file > group > test`) of each case that fails.
//! A case in KNOWN_FAILURES fails the file's test when it passes, as `it.fails` does. `suite_files_have_a_test`
//! checks that the list below names every file of the suite, so a file added upstream needs a line here.

use std::collections::BTreeSet;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::LazyLock;

use indexmap::IndexMap;
use pi_schema::formats::FORMATS;
use pi_schema::{CompileOptions, JsonSchema, compile};
use serde_json::Value;

use crate::suite::{SuiteFile, suite_files, suite_schemas};

const KNOWN_FAILURES: &[&str] = &[
    // Vocabularies switched off by a custom meta-schema are not supported.
    "draft2020-12/vocabulary > schema that uses custom metaschema with with no validation vocabulary > no validation: invalid number, but it still validates",
    "draft2020-12/optional/format-assertion > schema that uses custom metaschema with format-assertion: false > format-assertion: false: invalid string",
    "draft2020-12/optional/format-assertion > schema that uses custom metaschema with format-assertion: true > format-assertion: true: invalid string",
    // A $ref to a document of another draft is evaluated with the compile's draft.
    "draft2020-12/optional/cross-draft > refs to historic drafts are processed as historic drafts > first item not a string is valid",
    "draft7/optional/cross-draft > refs to future drafts are processed as future drafts > missing bar is invalid",
    // contentMediaType and contentEncoding are annotations.
    "draft7/optional/content > validation of string-encoded content based on media type > an invalid JSON document",
    "draft7/optional/content > validation of binary string-encoding > an invalid base64 string (% is not a valid character)",
    "draft7/optional/content > validation of binary-encoded media type documents > a validly-encoded invalid JSON document",
    "draft7/optional/content > validation of binary-encoded media type documents > an invalid base64 string that is valid JSON",
];

static SCHEMAS: LazyLock<IndexMap<String, JsonSchema>> = LazyLock::new(suite_schemas);

static FILES: LazyLock<Vec<SuiteFile>> = LazyLock::new(suite_files);

/// `describe(file.name)`: both cases of every test in the file.
fn describe_file(name: &str) {
    let file = FILES
        .iter()
        .find(|file| file.name == name)
        .unwrap_or_else(|| panic!("no suite file {name}"));
    // Format tests assert formats; everywhere else `format` is an annotation, as draft 2020-12 specifies.
    let options = CompileOptions {
        draft: Some(file.draft),
        schemas: Some(SCHEMAS.clone()),
        formats: file
            .name
            .contains("/optional/format/")
            .then(|| FORMATS.clone()),
        ..CompileOptions::default()
    };
    let mut failures = Vec::new();
    for group in &file.groups {
        for test in &group.tests {
            let title = format!(
                "{} > {} > {}",
                file.name, group.description, test.description
            );
            let known = KNOWN_FAILURES.contains(&title.as_str());
            // (known ? it.fails : it)(test.description)
            match (
                known,
                run_case(|| check_case(&group.schema, &options, &test.data, test.valid)),
            ) {
                (false, Err(error)) => failures.push(format!("{title}: {error}")),
                (true, Ok(())) => failures.push(format!(
                    "{title}: passes but is in KNOWN_FAILURES, remove it"
                )),
                _ => {}
            }
            // it(`${test.description} (errors agree with check)`)
            if let Err(error) = run_case(|| errors_agree_case(&group.schema, &options, &test.data))
            {
                failures.push(format!("{title} (errors agree with check): {error}"));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} failing cases in {name}:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// Runs one case, turning a panic into its failure.
fn run_case(case: impl FnOnce() -> Result<(), String>) -> Result<(), String> {
    catch_unwind(AssertUnwindSafe(case)).unwrap_or_else(|panic| {
        let message = panic
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| panic.downcast_ref::<&str>().map(|text| text.to_string()))
            .unwrap_or_default();
        Err(format!("panicked: {message}"))
    })
}

fn check_case(
    schema: &JsonSchema,
    options: &CompileOptions,
    data: &Value,
    valid: bool,
) -> Result<(), String> {
    let validator = compile(schema, options).map_err(|error| format!("compile failed: {error}"))?;
    let checked = validator.check(data).unwrap();
    if checked == valid {
        Ok(())
    } else {
        Err(format!("check returned {checked}, expected {valid}"))
    }
}

fn errors_agree_case(
    schema: &JsonSchema,
    options: &CompileOptions,
    data: &Value,
) -> Result<(), String> {
    let validator = compile(schema, options).map_err(|error| format!("compile failed: {error}"))?;
    let errors = validator.errors(data).unwrap();
    let checked = validator.check(data).unwrap();
    if errors.is_empty() == checked {
        Ok(())
    } else {
        Err(format!(
            "check returned {checked} with {} errors: {errors:?}",
            errors.len()
        ))
    }
}

macro_rules! suite_files {
    ($($test:ident => $name:literal,)*) => {
        $(
            #[test]
            fn $test() {
                describe_file($name);
            }
        )*

        const SUITE_FILE_NAMES: &[&str] = &[$($name),*];
    };
}

#[test]
fn suite_files_have_a_test() {
    let listed: BTreeSet<&str> = SUITE_FILE_NAMES.iter().copied().collect();
    let found: BTreeSet<&str> = FILES.iter().map(|file| file.name.as_str()).collect();
    assert_eq!(listed, found);
}

suite_files! {
    draft2020_12_additional_properties => "draft2020-12/additionalProperties",
    draft2020_12_all_of => "draft2020-12/allOf",
    draft2020_12_anchor => "draft2020-12/anchor",
    draft2020_12_any_of => "draft2020-12/anyOf",
    draft2020_12_boolean_schema => "draft2020-12/boolean_schema",
    draft2020_12_const => "draft2020-12/const",
    draft2020_12_contains => "draft2020-12/contains",
    draft2020_12_content => "draft2020-12/content",
    draft2020_12_default => "draft2020-12/default",
    draft2020_12_defs => "draft2020-12/defs",
    draft2020_12_dependent_required => "draft2020-12/dependentRequired",
    draft2020_12_dependent_schemas => "draft2020-12/dependentSchemas",
    draft2020_12_dynamic_ref => "draft2020-12/dynamicRef",
    draft2020_12_enum => "draft2020-12/enum",
    draft2020_12_exclusive_maximum => "draft2020-12/exclusiveMaximum",
    draft2020_12_exclusive_minimum => "draft2020-12/exclusiveMinimum",
    draft2020_12_format => "draft2020-12/format",
    draft2020_12_if_then_else => "draft2020-12/if-then-else",
    draft2020_12_infinite_loop_detection => "draft2020-12/infinite-loop-detection",
    draft2020_12_items => "draft2020-12/items",
    draft2020_12_max_contains => "draft2020-12/maxContains",
    draft2020_12_max_items => "draft2020-12/maxItems",
    draft2020_12_max_length => "draft2020-12/maxLength",
    draft2020_12_max_properties => "draft2020-12/maxProperties",
    draft2020_12_maximum => "draft2020-12/maximum",
    draft2020_12_min_contains => "draft2020-12/minContains",
    draft2020_12_min_items => "draft2020-12/minItems",
    draft2020_12_min_length => "draft2020-12/minLength",
    draft2020_12_min_properties => "draft2020-12/minProperties",
    draft2020_12_minimum => "draft2020-12/minimum",
    draft2020_12_multiple_of => "draft2020-12/multipleOf",
    draft2020_12_not => "draft2020-12/not",
    draft2020_12_one_of => "draft2020-12/oneOf",
    draft2020_12_optional_anchor => "draft2020-12/optional/anchor",
    draft2020_12_optional_bignum => "draft2020-12/optional/bignum",
    draft2020_12_optional_cross_draft => "draft2020-12/optional/cross-draft",
    draft2020_12_optional_dependencies_compatibility => "draft2020-12/optional/dependencies-compatibility",
    draft2020_12_optional_dynamic_ref => "draft2020-12/optional/dynamicRef",
    draft2020_12_optional_ecmascript_regex => "draft2020-12/optional/ecmascript-regex",
    draft2020_12_optional_float_overflow => "draft2020-12/optional/float-overflow",
    draft2020_12_optional_format_date_time => "draft2020-12/optional/format/date-time",
    draft2020_12_optional_format_date => "draft2020-12/optional/format/date",
    draft2020_12_optional_format_duration => "draft2020-12/optional/format/duration",
    draft2020_12_optional_format_ecmascript_regex => "draft2020-12/optional/format/ecmascript-regex",
    draft2020_12_optional_format_email => "draft2020-12/optional/format/email",
    draft2020_12_optional_format_hostname => "draft2020-12/optional/format/hostname",
    draft2020_12_optional_format_idn_email => "draft2020-12/optional/format/idn-email",
    draft2020_12_optional_format_idn_hostname => "draft2020-12/optional/format/idn-hostname",
    draft2020_12_optional_format_ipv4 => "draft2020-12/optional/format/ipv4",
    draft2020_12_optional_format_ipv6 => "draft2020-12/optional/format/ipv6",
    draft2020_12_optional_format_iri_reference => "draft2020-12/optional/format/iri-reference",
    draft2020_12_optional_format_iri => "draft2020-12/optional/format/iri",
    draft2020_12_optional_format_json_pointer => "draft2020-12/optional/format/json-pointer",
    draft2020_12_optional_format_regex => "draft2020-12/optional/format/regex",
    draft2020_12_optional_format_relative_json_pointer => "draft2020-12/optional/format/relative-json-pointer",
    draft2020_12_optional_format_time => "draft2020-12/optional/format/time",
    draft2020_12_optional_format_unknown => "draft2020-12/optional/format/unknown",
    draft2020_12_optional_format_uri_reference => "draft2020-12/optional/format/uri-reference",
    draft2020_12_optional_format_uri_template => "draft2020-12/optional/format/uri-template",
    draft2020_12_optional_format_uri => "draft2020-12/optional/format/uri",
    draft2020_12_optional_format_uuid => "draft2020-12/optional/format/uuid",
    draft2020_12_optional_format_assertion => "draft2020-12/optional/format-assertion",
    draft2020_12_optional_id => "draft2020-12/optional/id",
    draft2020_12_optional_no_schema => "draft2020-12/optional/no-schema",
    draft2020_12_optional_non_bmp_regex => "draft2020-12/optional/non-bmp-regex",
    draft2020_12_optional_ref_of_unknown_keyword => "draft2020-12/optional/refOfUnknownKeyword",
    draft2020_12_optional_unknown_keyword => "draft2020-12/optional/unknownKeyword",
    draft2020_12_pattern => "draft2020-12/pattern",
    draft2020_12_pattern_properties => "draft2020-12/patternProperties",
    draft2020_12_prefix_items => "draft2020-12/prefixItems",
    draft2020_12_properties => "draft2020-12/properties",
    draft2020_12_property_names => "draft2020-12/propertyNames",
    draft2020_12_ref => "draft2020-12/ref",
    draft2020_12_ref_remote => "draft2020-12/refRemote",
    draft2020_12_required => "draft2020-12/required",
    draft2020_12_type => "draft2020-12/type",
    draft2020_12_unevaluated_items => "draft2020-12/unevaluatedItems",
    draft2020_12_unevaluated_properties => "draft2020-12/unevaluatedProperties",
    draft2020_12_unique_items => "draft2020-12/uniqueItems",
    draft2020_12_vocabulary => "draft2020-12/vocabulary",
    draft7_additional_items => "draft7/additionalItems",
    draft7_additional_properties => "draft7/additionalProperties",
    draft7_all_of => "draft7/allOf",
    draft7_any_of => "draft7/anyOf",
    draft7_boolean_schema => "draft7/boolean_schema",
    draft7_const => "draft7/const",
    draft7_contains => "draft7/contains",
    draft7_default => "draft7/default",
    draft7_definitions => "draft7/definitions",
    draft7_dependencies => "draft7/dependencies",
    draft7_enum => "draft7/enum",
    draft7_exclusive_maximum => "draft7/exclusiveMaximum",
    draft7_exclusive_minimum => "draft7/exclusiveMinimum",
    draft7_format => "draft7/format",
    draft7_if_then_else => "draft7/if-then-else",
    draft7_infinite_loop_detection => "draft7/infinite-loop-detection",
    draft7_items => "draft7/items",
    draft7_max_items => "draft7/maxItems",
    draft7_max_length => "draft7/maxLength",
    draft7_max_properties => "draft7/maxProperties",
    draft7_maximum => "draft7/maximum",
    draft7_min_items => "draft7/minItems",
    draft7_min_length => "draft7/minLength",
    draft7_min_properties => "draft7/minProperties",
    draft7_minimum => "draft7/minimum",
    draft7_multiple_of => "draft7/multipleOf",
    draft7_not => "draft7/not",
    draft7_one_of => "draft7/oneOf",
    draft7_optional_bignum => "draft7/optional/bignum",
    draft7_optional_content => "draft7/optional/content",
    draft7_optional_cross_draft => "draft7/optional/cross-draft",
    draft7_optional_ecmascript_regex => "draft7/optional/ecmascript-regex",
    draft7_optional_float_overflow => "draft7/optional/float-overflow",
    draft7_optional_format_date_time => "draft7/optional/format/date-time",
    draft7_optional_format_date => "draft7/optional/format/date",
    draft7_optional_format_ecmascript_regex => "draft7/optional/format/ecmascript-regex",
    draft7_optional_format_email => "draft7/optional/format/email",
    draft7_optional_format_hostname => "draft7/optional/format/hostname",
    draft7_optional_format_idn_email => "draft7/optional/format/idn-email",
    draft7_optional_format_idn_hostname => "draft7/optional/format/idn-hostname",
    draft7_optional_format_ipv4 => "draft7/optional/format/ipv4",
    draft7_optional_format_ipv6 => "draft7/optional/format/ipv6",
    draft7_optional_format_iri_reference => "draft7/optional/format/iri-reference",
    draft7_optional_format_iri => "draft7/optional/format/iri",
    draft7_optional_format_json_pointer => "draft7/optional/format/json-pointer",
    draft7_optional_format_regex => "draft7/optional/format/regex",
    draft7_optional_format_relative_json_pointer => "draft7/optional/format/relative-json-pointer",
    draft7_optional_format_time => "draft7/optional/format/time",
    draft7_optional_format_unknown => "draft7/optional/format/unknown",
    draft7_optional_format_uri_reference => "draft7/optional/format/uri-reference",
    draft7_optional_format_uri_template => "draft7/optional/format/uri-template",
    draft7_optional_format_uri => "draft7/optional/format/uri",
    draft7_optional_id => "draft7/optional/id",
    draft7_optional_non_bmp_regex => "draft7/optional/non-bmp-regex",
    draft7_optional_unknown_keyword => "draft7/optional/unknownKeyword",
    draft7_pattern => "draft7/pattern",
    draft7_pattern_properties => "draft7/patternProperties",
    draft7_properties => "draft7/properties",
    draft7_property_names => "draft7/propertyNames",
    draft7_ref => "draft7/ref",
    draft7_ref_remote => "draft7/refRemote",
    draft7_required => "draft7/required",
    draft7_type => "draft7/type",
    draft7_unique_items => "draft7/uniqueItems",
}
