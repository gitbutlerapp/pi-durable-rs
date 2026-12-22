//! The display order of provider lists.

use pi_durable_rs_ai::models::Provider;
use pi_durable_rs_ai::providers::preferred::{
    PREFERRED_PROVIDER_IDS, ProviderLabel, compare_providers, is_preferred_provider,
};
use pretty_assertions::assert_eq;

const ZAI: ProviderLabel<'static> = label("zai", "Z.AI");
const OPENROUTER: ProviderLabel<'static> = label("openrouter", "OpenRouter");
const ANTHROPIC: ProviderLabel<'static> = label("anthropic", "Anthropic");
const RADIUS: ProviderLabel<'static> = label("radius", "Radius");
const GOOGLE: ProviderLabel<'static> = label("google", "Google");

const fn label(id: &'static str, name: &'static str) -> ProviderLabel<'static> {
    ProviderLabel { id, name }
}

#[track_caller]
fn assert_order(mut providers: Vec<ProviderLabel<'_>>, expected: &[&str]) {
    providers.sort_by(|a, b| compare_providers(*a, *b));
    let ids: Vec<&str> = providers.iter().map(|provider| provider.id).collect();
    assert_eq!(ids, expected);
}

#[test]
fn radius_is_preferred_over_openrouter() {
    assert_eq!(PREFERRED_PROVIDER_IDS, ["radius", "openrouter"]);
}

#[test]
fn orders_preferred_partners_first_in_their_order_then_the_rest_by_name() {
    assert_order(
        vec![ZAI, OPENROUTER, ANTHROPIC, RADIUS, GOOGLE],
        &["radius", "openrouter", "anthropic", "google", "zai"],
    );
}

#[test]
fn orders_names_without_regard_to_case() {
    assert_order(
        vec![ZAI, label("local", "my server"), GOOGLE],
        &["google", "local", "zai"],
    );
}

#[test]
fn orders_provider_values() {
    let provider = |label: ProviderLabel<'_>| Provider {
        id: label.id.to_owned(),
        name: label.name.to_owned(),
        ..Provider::default()
    };
    let mut providers = [provider(ANTHROPIC), provider(RADIUS)];
    providers.sort_by(|a, b| compare_providers(a, b));
    assert_eq!(
        providers.each_ref().map(|provider| provider.id.as_str()),
        ["radius", "anthropic"]
    );
}

#[test]
fn radius_is_a_preferred_partner() {
    assert!(is_preferred_provider("radius"));
}

#[test]
fn openrouter_is_a_preferred_partner() {
    assert!(is_preferred_provider("openrouter"));
}

#[test]
fn anthropic_is_not_a_preferred_partner() {
    assert!(!is_preferred_provider("anthropic"));
}
