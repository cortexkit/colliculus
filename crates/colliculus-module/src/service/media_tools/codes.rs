use colliculus_core::budget;
use cortexkit_role_media::errors::{Failure, Refusal, RefusalClass};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::json;
use subc_protocol::ErrorBody;

use crate::service::lifecycle::{database_damaged, DATABASE_DAMAGED};

macro_rules! codes {
    ($($name:ident => ($code:literal, $message:expr, $retry:literal)),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
        pub(crate) enum Code {
            $(#[serde(rename = $code)] $name,)+
            // Same public code as before, but startup needs the SQLite diagnosis.
            #[serde(rename = "task_unavailable")]
            StoreDamaged,
        }

        impl Code {
            pub(super) const ALL: &'static [Self] = &[$(Self::$name),+];

            pub(crate) fn as_str(self) -> &'static str { match self { $(Self::$name => $code,)+ Self::StoreDamaged => Self::TaskUnavailable.as_str() } }
            pub(crate) fn message(self) -> &'static str { match self { $(Self::$name => $message,)+ Self::StoreDamaged => Self::TaskUnavailable.message() } }
            pub(crate) fn retryable(self) -> bool { match self { $(Self::$name => $retry,)+ Self::StoreDamaged => Self::TaskUnavailable.retryable() } }
        }
    };
}

codes! {
    WorkerUnsupported => ("worker_unsupported", "Media tools are only available to Fonso sessions.", false),
    TaskNotFound => ("task_not_found", "The media task was not found.", false),
    RouteUnavailable => ("route_unavailable", "The media route is unavailable.", false),
    ArtifactUnavailable => ("artifact_unavailable", "Media artifact storage is unavailable.", true),
    EngineUnavailable => ("engine_unavailable", "The requested media engine is unavailable.", false),
    EngineSwitchedOff => ("engine_switched_off", colliculus_core::usage::trials::SWITCHED_OFF_MESSAGE, false),
    CatalogWithdrawn => ("catalog_withdrawn", crate::catalog::WITHDRAWN_MESSAGE, false),
    CatalogUnchecked => ("catalog_unchecked", crate::catalog::UNCHECKED_MESSAGE, true),
    InvalidParams => ("invalid_params", "A media tool parameter is invalid.", false),
    PrivacyLocalOnly => ("privacy_local_only", "This media must stay on your devices.", false),
    PriceUnknown => ("price_unknown", "The requested media has no known price.", false),
    InputUnavailable => ("input_unavailable", "The file for this order can't be read, or it changed after the order. Check its artifact id and order again.", false),
    SpendCheckUnavailable => ("spend_check_unavailable", "Spending Tracker isn't answering, so this request couldn't be checked. Try again in a moment. If the person has switched it off, they have to switch it on or remove it.", true),
    SpendingUnsettled => ("spending_unsettled", "Spending Tracker is still adding up earlier spending, so this order couldn't be checked. Try again in a moment.", true),
    SpendLimitReached => ("spend_limit_reached", budget::LIMIT_SENTENCE, false),
    KeyLimitReached => ("key_limit_reached", "The spending limit for the provider key that would pay for this was reached. Ask the person to raise it in Spending Tracker, or choose a model of another provider.", false),
    SpendUnsynced => ("spend_totals_unsynced", budget::UNSYNCED_SENTENCE, true),
    SpendRefused => ("spend_refused", budget::REFUSED_SENTENCE, false),
    Declined => ("declined", "The media request was declined.", false),
    TaskUnavailable => ("task_unavailable", "The media task could not be opened.", true),
    DiskFull => ("disk_full", "The disk of this computer is full, so Voice and Media can't save anything. Ask the person to make room, then try again.", false),
    ApprovalExpired => ("approval_expired", "The media approval expired.", false),
    PinUnavailable => ("pin_unavailable", "This model isn't available right now. List the models and choose another.", false),
    PriceChanged => ("price_changed", "The price increased after approval.", false),
    DeadlineExceeded => ("deadline_exceeded", "The media task ran out of time.", false),
    ScopeUnavailable => ("scope_unavailable", "The Fonso session is unavailable.", false),
    EngineFailed => ("engine_failed", "The media engine could not complete the request.", false),
    ResultNotSaved => ("result_not_saved", "The provider answered, but Voice and Media couldn't save the result. The provider has probably charged for it. Ask before you try again.", false),
    ResultGone => ("vendor_result_gone", "The result is gone from the provider. The provider may still have charged for it. Ask before you try again.", false),
    Interrupted => ("interrupted", "Voice and Media restarted or stopped while the provider was making this. The provider may still charge for it. Ask before you try again.", false),
    NotStarted => ("ended_before_start", "Voice and Media was updated or restarted before this began. Nothing was spent. Ask again.", false),
    ModelWithdrawn => ("model_withdrawn", "This model isn't offered any more. List the models and choose another.", false),
    NoCredit => ("vendor_billing", "The provider account has no credit left, or its payment failed. Ask the person to add credit there, or choose a model of another provider.", false),
    KeyRefused => ("credential_invalid", "The provider refused its key, or there is no usable key for it. Ask the person to check the key in Credential Vault, or choose a model of another provider.", false),
    RateLimited => ("vendor_rate_limited", "The provider takes no more requests from this account for now. Wait a few minutes and try again, or choose another model.", false),
    ProviderUnavailable => ("vendor_unavailable", "The provider can't be reached, or it has a fault. Try again in a few minutes, or choose a model of another provider.", false),
    ProxyUnreachable => ("proxy_unreachable", "The provider can't be reached because the proxy on this computer's network doesn't answer. Ask the person to check the proxy.", false),
    ProxyRefused => ("proxy_refused", "The proxy on this computer's network doesn't allow connections to this provider. Ask the person to allow them, or choose a model of another provider.", false),
    ProxyWantsSignIn => ("proxy_wants_sign_in", "The proxy on this computer's network wants a sign-in. Ask the person to check the proxy settings.", false),
    ConnectionUntrusted => ("connection_untrusted", "The connection to the provider isn't safe, because its certificate can't be trusted. Ask the person to check this computer's clock and proxy.", false),
    TookTooLong => ("vendor_timeout", "The provider took too long, so Voice and Media stopped waiting. The provider may still charge for it. Ask before you try again.", false),
    TooLarge => ("input_too_large", "This file is too large for this model. Choose a model that takes larger files, or split the file.", false),
    TooLong => ("input_too_long", "This recording is too long for this model. Choose a model that takes longer recordings, or split the recording.", false),
    LanguageUnknown => ("language_not_supported", "This model doesn't know the language of the recording. Choose another model.", false),
    Unknown => ("unknown", "The media task ended for a reason that this version of Voice and Media doesn't know.", false),
}

/// A task's record can hold a code that a newer version of Voice and Media wrote before
/// the person went back to this one. The rest of the record is still good, so the task
/// keeps its results and its place.
impl<'de> Deserialize<'de> for Code {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let code = String::deserialize(deserializer)?;
        Ok(Self::known(&code).unwrap_or(Self::Unknown))
    }
}

impl Code {
    pub(super) fn from_local_store(error: &Refusal) -> Self {
        if database_damaged(error) {
            Self::StoreDamaged
        } else {
            Self::TaskUnavailable
        }
    }

    pub(super) fn startup_refusal(self) -> Refusal {
        let mut refusal = crate::service::internal_error(self.message());
        if self == Self::StoreDamaged {
            refusal
                .detail
                .members
                .insert("reason".into(), DATABASE_DAMAGED.into());
        }
        refusal
    }

    /// The code of a stored reason, if the reason has a sentence of its own.
    pub(super) fn known(code: &str) -> Option<Self> {
        Self::ALL
            .iter()
            .copied()
            .find(|known| known.as_str() == code)
    }

    /// The refusal with this code, where it depends on the cause whether another
    /// try can succeed.
    pub(super) fn refusal(self, retryable: bool) -> ErrorBody {
        let detail = if matches!(self, Self::SpendCheckUnavailable | Self::SpendingUnsettled) {
            json!({"retryable": retryable, "class": "transient", "retry_after_ms": budget::CHECK_RETRY_MS})
        } else {
            json!({"retryable": retryable})
        };
        ErrorBody::new(self.as_str(), self.message()).with_detail(detail)
    }

    /// A job of a media task ends with this. A transient one of which nothing was
    /// sent is made again after a pause.
    pub(super) fn failure(self, class: RefusalClass) -> Failure {
        let failure = Failure::new(self.as_str().into(), class, self.message().into());
        if failure.class == RefusalClass::Transient
            && matches!(self, Self::SpendCheckUnavailable | Self::SpendingUnsettled)
        {
            failure.with_retry_after_ms(budget::CHECK_RETRY_MS)
        } else {
            failure
        }
    }

    pub(super) fn field(field: &str) -> ErrorBody {
        let code = Self::InvalidParams;
        // A Fonso's program shows the message alone, so it has to name the parameter.
        let message = format!(
            "Check the parameter `{field}`: it's missing, or its value doesn't fit here. The action `models` lists what each model takes."
        );
        ErrorBody::new(code.as_str(), message)
            .with_detail(json!({"retryable": code.retryable(), "field": field}))
    }
}

impl From<Code> for ErrorBody {
    fn from(code: Code) -> Self {
        code.refusal(code.retryable())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spend_outage_tells_a_fonso_what_to_do_if_the_tracker_is_off() {
        let refusal: ErrorBody = Code::SpendCheckUnavailable.into();
        assert_eq!(refusal.code, "spend_check_unavailable");
        assert_eq!(refusal.message, "Spending Tracker isn't answering, so this request couldn't be checked. Try again in a moment. If the person has switched it off, they have to switch it on or remove it.");
    }
}
