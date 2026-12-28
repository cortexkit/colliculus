use cortexkit_role_media::describe::Kind;
use serde::{Serialize, Serializer};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum EngineState {
    Ready,
    NeedsKey,
    SignInAgain,
    KeysUnread,
    KeyNotAccepted,
    SwitchedOff,
    NoPrice,
    Withdrawn,
    CatalogUnavailable,
    NotInstalled,
    CantRun,
    CheckFailed,
    NotAnswering,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum UnavailableReason {
    NoActiveKey,
    UnusableKey,
    KeysUnread,
    KeyHostMismatch,
    SwitchedOff,
    Unpriced,
    CatalogWithdrawn,
    Decommissioned,
    TrustUnknown,
    CatalogUnread,
    CatalogOutdated,
    ModelUnknown,
    NoHttpsAddress,
    InvalidAddress,
    NotInstalled,
    CantRun,
    CheckFailed,
    NoAnswer,
}

impl UnavailableReason {
    // Keep health text and the app state together: distinct failures can give an
    // operator more detail than an app needs for the action it offers.
    fn details(self) -> (&'static str, EngineState) {
        use EngineState::*;
        match self {
            Self::NoActiveKey => ("no active key mapped to this provider", NeedsKey),
            Self::UnusableKey => ("its key needs a new sign-in, or was refused", SignInAgain),
            Self::KeysUnread => ("vault key list not read yet", KeysUnread),
            Self::KeyHostMismatch => ("no key allows the wire.api host", KeyNotAccepted),
            Self::SwitchedOff => ("its reply couldn't be read and nothing on this computer shows that it ever gave a result; it is off for a day, or until Voice and Media is updated", SwitchedOff),
            Self::Unpriced => ("a rate key is unpriced", NoPrice),
            Self::CatalogWithdrawn => ("model catalog withdrawn", Withdrawn),
            Self::Decommissioned => ("decommissioned", Withdrawn),
            Self::TrustUnknown => ("model catalog trust can't be checked", CatalogUnavailable),
            Self::CatalogUnread => ("no catalog read has succeeded", CatalogUnavailable),
            Self::CatalogOutdated => ("no catalog read since the model catalog's trust changed", CatalogUnavailable),
            Self::ModelUnknown => ("catalog has no such model", CatalogUnavailable),
            Self::NoHttpsAddress => ("catalog serves no https wire.api", CatalogUnavailable),
            Self::InvalidAddress => ("catalog wire.api is not a valid URL", CatalogUnavailable),
            Self::NotInstalled => ("not installed on this computer", NotInstalled),
            Self::CantRun => ("this computer can't run it", CantRun),
            Self::CheckFailed => ("it failed its own check on this computer", CheckFailed),
            Self::NoAnswer => ("the Local AI Engine doesn't answer", NotAnswering),
        }
    }

    pub(crate) fn text(self) -> &'static str {
        self.details().0
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub(super) struct EngineAvailability {
    pub(super) engines: Vec<EngineAvailabilityRow>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) automatic: Option<&'static str>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(super) struct EngineAvailabilityRow {
    pub(super) kind: Kind,
    pub(super) provider: String,
    pub(super) model: String,
    pub(super) local: bool,
    #[serde(rename = "state", serialize_with = "serialize_state")]
    pub(super) unavailable: Option<UnavailableReason>,
}

fn serialize_state<S: Serializer>(
    reason: &Option<UnavailableReason>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    reason
        .map_or(EngineState::Ready, |reason| reason.details().1)
        .serialize(serializer)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn engines_read_serializes_the_state_for_each_reason() {
        use UnavailableReason::*;
        for (unavailable, expected) in [
            (None, "ready"),
            (Some(NoActiveKey), "needs_key"),
            (Some(UnusableKey), "sign_in_again"),
            (Some(KeysUnread), "keys_unread"),
            (Some(KeyHostMismatch), "key_not_accepted"),
            (Some(SwitchedOff), "switched_off"),
            (Some(Unpriced), "no_price"),
            (Some(CatalogWithdrawn), "withdrawn"),
            (Some(Decommissioned), "withdrawn"),
            (Some(TrustUnknown), "catalog_unavailable"),
            (Some(CatalogUnread), "catalog_unavailable"),
            (Some(CatalogOutdated), "catalog_unavailable"),
            (Some(ModelUnknown), "catalog_unavailable"),
            (Some(NoHttpsAddress), "catalog_unavailable"),
            (Some(InvalidAddress), "catalog_unavailable"),
            (Some(NotInstalled), "not_installed"),
            (Some(CantRun), "cant_run"),
            (Some(CheckFailed), "check_failed"),
            (Some(NoAnswer), "not_answering"),
        ] {
            let row = EngineAvailabilityRow {
                kind: Kind::Transcribe,
                provider: "example".into(),
                model: "some-model".into(),
                local: false,
                unavailable,
            };
            let body = serde_json::to_value(row).unwrap();
            assert_eq!(body["state"], expected, "{unavailable:?}");
            assert_eq!(body.as_object().unwrap().len(), 5);
        }
    }
}
