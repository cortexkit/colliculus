use cortexkit_role_budget::Verdict;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

const OUTAGE_ALLOWANCE_NANOS: u64 = 500_000_000;

#[derive(Clone, Copy)]
pub(super) struct Question<'a> {
    pub request_id: &'a str,
    pub minute: Option<u64>,
    pub estimate: Option<u64>,
}

#[derive(Default, Deserialize, Serialize)]
pub(super) struct Allowance {
    spent_nanos: u64,
    blocked: bool,
    started: bool,
    exhausted: bool,
    #[serde(skip)]
    granted: HashSet<(String, Option<u64>)>,
}

#[derive(Default)]
pub(super) struct Grant {
    pub permitted: bool,
    pub changed: bool,
}

impl Allowance {
    /// Returns whether the state kept across restarts changed.
    pub fn observe(&mut self, verdict: &Verdict) -> bool {
        match verdict {
            Verdict::Allow { .. } => {
                let changed = self.started || self.blocked;
                *self = Self::default();
                changed
            }
            Verdict::Refuse { .. } | Verdict::Pending { .. } | Verdict::Wait { .. } => {
                !std::mem::replace(&mut self.blocked, true)
            }
            _ => false,
        }
    }

    pub fn grant(&mut self, question: Question<'_>) -> Grant {
        let Some(estimate) = question.estimate.filter(|_| !self.blocked) else {
            return Grant::default();
        };
        let id = (question.request_id.to_owned(), question.minute);
        if self.granted.contains(&id) {
            return Grant {
                permitted: true,
                changed: false,
            };
        }
        let remaining = OUTAGE_ALLOWANCE_NANOS.saturating_sub(self.spent_nanos);
        if estimate > remaining {
            return Grant {
                permitted: false,
                changed: self.started && self.log_exhausted(),
            };
        }
        self.spent_nanos += estimate;
        // A replay of a free question is still free and needn't occupy memory.
        if estimate != 0 {
            self.granted.insert(id);
        }
        let first = !std::mem::replace(&mut self.started, true);
        if first {
            tracing::info!(
                "spending tracker unavailable; voice messages, dictation and calls are proceeding without a spend-limit check up to $0.50 in total"
            );
        }
        let exhausted = estimate == remaining && self.log_exhausted();
        Grant {
            permitted: true,
            changed: first || estimate != 0 || exhausted,
        }
    }

    fn log_exhausted(&mut self) -> bool {
        let first = !std::mem::replace(&mut self.exhausted, true);
        if first {
            tracing::info!("spending tracker outage allowance is used up for this check");
        }
        first
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_role_budget::{Period, Scope, SpendLimit};

    fn charge(allowance: &mut Allowance, request_id: &str, estimate: Option<u64>) -> bool {
        allowance
            .grant(Question {
                request_id,
                minute: None,
                estimate,
            })
            .permitted
    }

    #[test]
    fn allowance_counts_only_known_prices_once_and_never_overspends() {
        let mut allowance = Allowance::default();
        assert!(!charge(&mut allowance, "unpriced", None));
        assert!(!charge(&mut allowance, "overflow", Some(u64::MAX)));
        assert!(charge(&mut allowance, "first", Some(300_000_000)));
        assert!(charge(&mut allowance, "first", Some(300_000_000)));
        assert!(!charge(&mut allowance, "too-much", Some(200_000_001)));
        assert!(charge(&mut allowance, "fits", Some(200_000_000)));
        assert!(!charge(&mut allowance, "exhausted", Some(1)));
        assert!(charge(&mut allowance, "free", Some(0)));
    }

    #[test]
    fn allowance_wait_refuse_and_pending_block_without_clearing_it_only_allow_resets() {
        let limit = SpendLimit::new(Scope::Overall, Period::Day, 1_000, 1_000, 10_000);
        for verdict in [
            Verdict::Refuse {
                limit: limit.clone(),
            },
            Verdict::Pending {
                limit: limit.clone(),
                card_id: "fixture-card".into(),
            },
            Verdict::wait(250),
        ] {
            let mut allowance = Allowance::default();
            assert!(charge(&mut allowance, "first", Some(1)));
            assert!(allowance.observe(&verdict));
            assert_eq!(allowance.spent_nanos, 1);
            assert!(!charge(&mut allowance, "new", Some(0)));
            assert!(!charge(&mut allowance, "first", Some(1)));
            assert!(allowance.observe(&Verdict::allow()));
            assert!(charge(&mut allowance, "first", Some(500_000_000)));
            assert!(!charge(&mut allowance, "next", Some(1)));
        }
    }
}
