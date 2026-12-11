//! Durable catalog answers, including authoritative negative answers.

use crate::store::{Migration, Store, StoreResult};
use rusqlite::{params, types::Type, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogEntry {
    // Caches written before decommissioning was tracked contain live entries.
    #[serde(default)]
    pub decommissioned: bool,
    pub wire_api: Option<String>,
    pub price_states: BTreeMap<String, String>,
    #[serde(default)]
    pub pricing: Pricing,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pricing {
    pub usd: BTreeMap<String, Rate>,
    pub video_tokens_per_second: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rate {
    pub units: u64,
    pub exponent: u8,
    pub per: u64,
}

impl Rate {
    /// Round fractional nanos up so small estimates do not silently become zero.
    pub fn estimate(&self, quantity: u64, quantity_denominator: u64) -> u64 {
        let mut numerator = u128::from(self.units) * u128::from(quantity);
        if numerator == 0 || self.per == 0 || quantity_denominator == 0 {
            return 0;
        }
        let mut denominator = u128::from(self.per) * u128::from(quantity_denominator);
        if self.exponent <= 9 {
            numerator = numerator.saturating_mul(10_u128.pow(u32::from(9 - self.exponent)));
        } else {
            let Some(scaled) = 10_u128
                .checked_pow(u32::from(self.exponent - 9))
                .and_then(|scale| denominator.checked_mul(scale))
            else {
                return 1;
            };
            denominator = scaled;
        }
        numerator
            .div_ceil(denominator)
            .min(u128::from(cortexkit_role_budget::MAX_NANOS)) as u64
    }
}

impl CatalogEntry {
    pub fn is_priced(&self, rate_key: &str) -> bool {
        matches!(
            self.price_states.get(rate_key).map(String::as_str),
            Some("priced" | "stated_zero")
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CatalogValue {
    Entry(CatalogEntry),
    Tombstone,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogAnswer {
    pub resolved_at_ms: Option<i64>,
    pub value: CatalogValue,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogRecord {
    pub resolved_at_ms: i64,
    pub value: CatalogValue,
}

pub fn migrations() -> &'static [Migration] {
    &[Migration {
        module: "catalog",
        version: 1,
        sql: "CREATE TABLE catalog_records (
            provider TEXT NOT NULL,
            model TEXT NOT NULL,
            resolved_at_ms INTEGER NOT NULL CHECK (resolved_at_ms >= 0),
            answer_json TEXT NOT NULL,
            PRIMARY KEY (provider, model)
        );",
    }]
}

pub fn record(store: &Store, provider: &str, model: &str) -> StoreResult<Option<CatalogRecord>> {
    store
        .connection()
        .query_row(
            "SELECT resolved_at_ms, answer_json FROM catalog_records WHERE provider=?1 AND model=?2",
            params![provider, model],
            |row| {
                let json: String = row.get(1)?;
                let value = serde_json::from_str(&json).map_err(|error| {
                    rusqlite::Error::FromSqlConversionFailure(1, Type::Text, Box::new(error))
                })?;
                Ok(CatalogRecord {
                    resolved_at_ms: row.get(0)?,
                    value,
                })
            },
        )
        .optional()
}

/// Resolve missing timestamps and compare versions in the same atomic write.
/// Negative timestamps mean the source has no timestamp, not an older answer.
pub fn apply(
    store: &Store,
    provider: &str,
    model: &str,
    answer: &CatalogAnswer,
) -> StoreResult<bool> {
    let json = serde_json::to_string(&answer.value)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    let changed = store.connection().execute(
        "INSERT INTO catalog_records (provider, model, resolved_at_ms, answer_json)
         VALUES (?1, ?2, COALESCE(?3,
             (SELECT resolved_at_ms FROM catalog_records WHERE provider=?1 AND model=?2), 0), ?4)
         ON CONFLICT(provider, model) DO UPDATE SET
             resolved_at_ms=excluded.resolved_at_ms, answer_json=excluded.answer_json
         WHERE excluded.resolved_at_ms >= catalog_records.resolved_at_ms",
        params![
            provider,
            model,
            answer.resolved_at_ms.filter(|timestamp| *timestamp >= 0),
            json
        ],
    )?;
    Ok(changed != 0)
}

#[cfg(test)]
mod tests;
