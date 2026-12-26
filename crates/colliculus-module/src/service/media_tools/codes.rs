use serde::{Deserialize, Serialize};
use serde_json::json;
use subc_protocol::ErrorBody;

macro_rules! codes {
    ($($name:ident => ($code:literal, $message:expr, $retry:literal)),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
        pub(crate) enum Code { $(#[serde(rename = $code)] $name),+ }

        impl Code {
            pub(super) const ALL: &'static [Self] = &[$(Self::$name),+];

            pub(crate) fn as_str(self) -> &'static str { match self { $(Self::$name => $code),+ } }
            pub(crate) fn message(self) -> &'static str { match self { $(Self::$name => $message),+ } }
            pub(crate) fn retryable(self) -> bool { match self { $(Self::$name => $retry),+ } }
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
    InputUnavailable => ("input_unavailable", "The media input is unavailable.", false),
    SpendCheckUnavailable => ("spend_check_unavailable", "The Spending Tracker could not check this request.", true),
    SpendLimitReached => ("spend_limit_reached", "The spending limit was reached.", false),
    Declined => ("declined", "The media request was declined.", false),
    TaskUnavailable => ("task_unavailable", "The media task could not be opened.", true),
    ApprovalExpired => ("approval_expired", "The media approval expired.", false),
    PinUnavailable => ("pin_unavailable", "The requested engine pin is unavailable.", false),
    PriceChanged => ("price_changed", "The price increased after approval.", false),
    DeadlineExceeded => ("deadline_exceeded", "The media task ran out of time.", false),
    ScopeUnavailable => ("scope_unavailable", "The Fonso session is unavailable.", false),
    EngineFailed => ("engine_failed", "The media engine could not complete the request.", false),
    Interrupted => ("interrupted", "Media generation was interrupted.", false),
}

impl Code {
    /// The refusal with this code, where it depends on the cause whether another
    /// try can succeed.
    pub(super) fn refusal(self, retryable: bool) -> ErrorBody {
        ErrorBody::new(self.as_str(), self.message()).with_detail(json!({"retryable": retryable}))
    }

    pub(super) fn field(field: &str) -> ErrorBody {
        let code = Self::InvalidParams;
        ErrorBody::new(code.as_str(), code.message())
            .with_detail(json!({"retryable": code.retryable(), "field": field}))
    }
}

impl From<Code> for ErrorBody {
    fn from(code: Code) -> Self {
        code.refusal(code.retryable())
    }
}
