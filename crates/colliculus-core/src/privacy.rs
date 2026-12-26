//! The person's choice of what may leave their devices, enforced before remote work.

use cortexkit_role_media::{
    bias::{MediaPrivacy, Privacy, PrivacyRule},
    describe::Kind,
    errors::{privacy_local_only, Refusal},
};
use std::sync::{Arc, PoisonError, RwLock};

/// Every kind of media the contract knows.
const KINDS: [Kind; 6] = [
    Kind::Transcribe,
    Kind::Synthesize,
    Kind::Image,
    Kind::Video,
    Kind::StreamTranscribe,
    Kind::Realtime,
];

/// The rule that applies to a kind: the person's own, or this module's default.
///
/// A kind without a rule may go to a cloud engine, as the settings page says for
/// images and calls, and sends no spelling hints. Don't use the media contract's
/// `privacy_for` here: it reads a missing rule as "keep local", for apps that
/// receive the rules from this module and must not send media when a rule is absent.
pub fn rule_for(privacy: &Privacy, kind: &Kind) -> PrivacyRule {
    privacy
        .get(kind)
        .cloned()
        .unwrap_or_else(|| PrivacyRule::new(MediaPrivacy::RemoteAllowed, false))
}

/// The rules that apps get in context packs. Apps read a missing kind as "keep
/// local", so every kind is named with the rule that this module enforces.
pub(crate) fn served_rules(privacy: &Privacy) -> Privacy {
    let mut served = privacy.clone();
    for kind in KINDS {
        let rule = rule_for(privacy, &kind);
        served.insert(kind, rule);
    }
    served
}

/// The person's rules, by kind of media. Clones share the same rules, so jobs,
/// streams and calls always enforce the same choice.
///
/// A running module never changes them: a new setting takes effect when the
/// service restarts the module. Every check still reads them again, because the
/// conformance kit changes a rule while a job waits and while a call runs.
#[derive(Clone, Debug, Default)]
pub struct MediaRules(Arc<RwLock<Privacy>>);

impl From<Privacy> for MediaRules {
    fn from(privacy: Privacy) -> Self {
        Self(Arc::new(RwLock::new(privacy)))
    }
}

impl MediaRules {
    /// Refuse media the person keeps on their devices, unless a local engine runs it.
    pub fn check(&self, kind: &Kind, local: bool) -> Result<(), Refusal> {
        let rules = self.0.read().unwrap_or_else(PoisonError::into_inner);
        if !local && rule_for(&rules, kind).media == MediaPrivacy::LocalOnly {
            return Err(privacy_local_only());
        }
        Ok(())
    }

    /// Whether spelling hints may go to a cloud engine with this kind of media.
    pub fn allows_names(&self, kind: &Kind) -> bool {
        let rules = self.0.read().unwrap_or_else(PoisonError::into_inner);
        rule_for(&rules, kind).bias_remote
    }

    /// Set one kind's rule, or remove it, for every holder of these rules.
    /// Only tests and the conformance kit do this.
    pub fn set(&self, kind: Kind, rule: Option<PrivacyRule>) {
        let mut rules = self.0.write().unwrap_or_else(PoisonError::into_inner);
        match rule {
            Some(rule) => rules.insert(kind, rule),
            None => rules.remove(&kind),
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_a_present_local_only_rule_for_the_same_kind_refuses_a_remote_engine() {
        let rules = MediaRules::from(Privacy::from([(
            Kind::Transcribe,
            PrivacyRule::new(MediaPrivacy::LocalOnly, true),
        )]));
        let shared = rules.clone();
        assert_eq!(
            serde_json::to_value(rules.check(&Kind::Transcribe, false).unwrap_err()).unwrap(),
            json!({"code":"privacy_local_only",
                "message":"Your privacy settings keep this on your devices, so it was not sent to an online service",
                "detail":{"class":"permanent"}})
        );
        rules.check(&Kind::Transcribe, true).unwrap();
        rules.check(&Kind::StreamTranscribe, false).unwrap();
        rules.set(
            Kind::Transcribe,
            Some(PrivacyRule::new(MediaPrivacy::RemoteAllowed, false)),
        );
        shared.check(&Kind::Transcribe, false).unwrap();
    }
}
