//! Display order for provider lists, independent of provider factories and model catalogs.

use std::cmp::Ordering;

use pi_durable_rs_js::locale_compare;

use crate::models::Provider;

/// Ids of the preferred partner providers, most preferred first.
pub const PREFERRED_PROVIDER_IDS: &[&str] = &["radius", "openrouter"];

/// What [`compare_providers`] reads of a provider. Implement `From<&T>` for it to sort a list of your own type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProviderLabel<'a> {
    pub id: &'a str,
    pub name: &'a str,
}

impl<'a> From<&'a Provider> for ProviderLabel<'a> {
    fn from(provider: &'a Provider) -> Self {
        Self {
            id: &provider.id,
            name: &provider.name,
        }
    }
}

/// Whether the provider is a preferred partner.
pub fn is_preferred_provider(provider_id: &str) -> bool {
    PREFERRED_PROVIDER_IDS.contains(&provider_id)
}

/// Orders providers: preferred partners first, in their order, then all others alphabetically by name.
pub fn compare_providers<'a, 'b>(
    a: impl Into<ProviderLabel<'a>>,
    b: impl Into<ProviderLabel<'b>>,
) -> Ordering {
    let (a, b) = (a.into(), b.into());
    preferred_rank(a.id)
        .cmp(&preferred_rank(b.id))
        .then_with(|| locale_compare(a.name, b.name))
}

fn preferred_rank(provider_id: &str) -> usize {
    PREFERRED_PROVIDER_IDS
        .iter()
        .position(|id| *id == provider_id)
        .unwrap_or(PREFERRED_PROVIDER_IDS.len())
}
