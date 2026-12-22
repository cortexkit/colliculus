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
    /// The trust period the catalog served this answer in. `None` from a
    /// Model Catalog that serves no trust.
    pub trust_id: Option<String>,
    pub resolved_at_ms: Option<i64>,
    pub value: CatalogValue,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogRecord {
    /// The trust period this copy was read in. `None` for copies saved before
    /// trust was recorded, or read from a Model Catalog that serves none.
    pub trust_id: Option<String>,
    pub resolved_at_ms: i64,
    pub value: CatalogValue,
}

pub fn migrations() -> &'static [Migration] {
    &[
        Migration {
            module: "catalog",
            version: 1,
            sql: "CREATE TABLE catalog_records (
            provider TEXT NOT NULL,
            model TEXT NOT NULL,
            resolved_at_ms INTEGER NOT NULL CHECK (resolved_at_ms >= 0),
            answer_json TEXT NOT NULL,
            PRIMARY KEY (provider, model)
        );",
        },
        // Only additions: a build that knows version 1 names the columns it
        // reads and writes, so it can still use the store after a rollback.
        // It leaves `trust_id` as it was, which at worst asks for a new read.
        Migration {
            module: "catalog",
            version: 2,
            sql: "ALTER TABLE catalog_records ADD COLUMN trust_id TEXT;
        CREATE TABLE catalog_trust_seen (id INTEGER PRIMARY KEY CHECK (id=1), seen TEXT NOT NULL);",
        },
    ]
}

/// What was last seen of Model Catalog's trust, kept across restarts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrustSeen {
    /// The catalog that answered was too old to serve trust. Its data may still
    /// be used after a restart while it is down.
    NotServed,
    Verified,
    /// Holds until trust is seen verified, even if the trust file disappears.
    Withdrawn,
    FirstReleasePending,
}

impl TrustSeen {
    const ALL: [(Self, &'static str); 4] = [
        (Self::NotServed, "not_served"),
        (Self::Verified, "verified"),
        (Self::Withdrawn, "withdrawn"),
        (Self::FirstReleasePending, "first_release_pending"),
    ];
}

pub fn trust_seen(store: &Store) -> StoreResult<Option<TrustSeen>> {
    let seen: Option<String> = store
        .connection()
        .query_row("SELECT seen FROM catalog_trust_seen", [], |row| row.get(0))
        .optional()?;
    Ok(TrustSeen::ALL
        .into_iter()
        .find(|(_, name)| seen.as_deref() == Some(*name))
        .map(|(seen, _)| seen))
}

pub fn set_trust_seen(store: &Store, seen: TrustSeen) -> StoreResult<()> {
    let name = TrustSeen::ALL
        .into_iter()
        .find(|(value, _)| *value == seen)
        .map(|(_, name)| name);
    store
        .connection()
        .execute(
            "INSERT INTO catalog_trust_seen (id, seen) VALUES (1, ?1)
             ON CONFLICT(id) DO UPDATE SET seen=excluded.seen",
            [name],
        )
        .map(|_| ())
}

pub fn record(store: &Store, provider: &str, model: &str) -> StoreResult<Option<CatalogRecord>> {
    store
        .connection()
        .query_row(
            "SELECT resolved_at_ms, answer_json, trust_id FROM catalog_records WHERE provider=?1 AND model=?2",
            params![provider, model],
            |row| {
                let json: String = row.get(1)?;
                let value = serde_json::from_str(&json).map_err(|error| {
                    rusqlite::Error::FromSqlConversionFailure(1, Type::Text, Box::new(error))
                })?;
                Ok(CatalogRecord {
                    trust_id: row.get(2)?,
                    resolved_at_ms: row.get(0)?,
                    value,
                })
            },
        )
        .optional()
}

/// Resolve missing timestamps and compare versions in the same atomic write.
/// Negative timestamps mean the source has no timestamp, not an older answer.
/// Timestamps only order answers of one trust period: an answer from another
/// period replaces the copy, and inherits no timestamp from it.
pub fn apply(
    store: &Store,
    provider: &str,
    model: &str,
    answer: &CatalogAnswer,
) -> StoreResult<bool> {
    let json = serde_json::to_string(&answer.value)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    let changed = store.connection().execute(
        "INSERT INTO catalog_records (provider, model, resolved_at_ms, answer_json, trust_id)
         VALUES (?1, ?2, COALESCE(?3,
             (SELECT resolved_at_ms FROM catalog_records
              WHERE provider=?1 AND model=?2 AND trust_id IS ?5), 0), ?4, ?5)
         ON CONFLICT(provider, model) DO UPDATE SET
             resolved_at_ms=excluded.resolved_at_ms, answer_json=excluded.answer_json,
             trust_id=excluded.trust_id
         WHERE excluded.trust_id IS NOT catalog_records.trust_id
             OR excluded.resolved_at_ms >= catalog_records.resolved_at_ms",
        params![
            provider,
            model,
            answer.resolved_at_ms.filter(|timestamp| *timestamp >= 0),
            json,
            answer.trust_id
        ],
    )?;
    Ok(changed != 0)
}

#[cfg(test)]
mod tests;
