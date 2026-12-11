use colliculus_core::jobs::ToolJobSnapshot;
use cortexkit_role_media::errors::Refusal;
use serde::Serialize;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

macro_rules! codes {
    ($($(#[$attr:meta])* $name:ident => ($code:literal, $message:literal, $retry:literal)),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub(in crate::service) enum Code { $($(#[$attr])* $name),+ }
        impl Code {
            pub(in crate::service) fn as_str(self) -> &'static str { match self { $(Self::$name => $code),+ } }
            fn message(self) -> &'static str { match self { $(Self::$name => $message),+ } }
            fn retryable(self) -> bool { match self { $(Self::$name => $retry),+ } }
        }
    };
}

codes! {
    InvalidInput => ("invalid_input", "Check the image arguments.", false),
    NotAdmitted => ("not_admitted", "Only an Alfonso or its worker can make images.", false),
    MediaReplyRequired => ("not_admitted", "Worker runs need a tool route that can return images.", false),
    ApprovalDeclined => ("approval_declined", "The image request wasn't approved.", false),
    ApprovalUnavailable => ("approval_unavailable", "Image approval was unavailable.", true),
    PrivacyLocalOnly => ("privacy_local_only", "Images must stay on your devices, but no local image engine is available.", false),
    NoEngineForFormat => ("no_engine_for_format", "No engine can make the requested format.", false),
    RouteUnavailable => ("route_unavailable", "Couldn't reach an image engine.", true),
    QueueFull => ("queue_full", "The image queue is full.", true),
    LanePaused => ("lane_paused", "Image jobs are paused.", true),
    UnsupportedAspect => ("unsupported_aspect", "The engine doesn't make images in this orientation.", false),
    VendorUnavailable => ("vendor_unavailable", "The image engine is temporarily unavailable.", true),
    VendorRefused => ("vendor_refused", "The image engine refused the request.", false),
    VendorBilling => ("vendor_billing", "The image engine reported a billing problem.", false),
    EngineUnavailable => ("engine_unavailable", "The image engine couldn't sign in.", false),
    BadOutput => ("bad_output", "The engine didn't return a usable image.", false),
    OutputUnavailable => ("output_unavailable", "Couldn't read the finished image.", true),
    ReplyTooLarge => ("reply_too_large", "The image doesn't fit in the reply.", false),
    TimedOut => ("timed_out", "The image request ran out of time.", true),
    ArtifactUnavailable => ("artifact_unavailable", "Couldn't save the image as an artifact.", true),
    InternalError => ("internal_error", "Couldn't complete the image request.", true),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::service) struct PositionFailure {
    pub code: Code,
    retry_after_ms: Option<u64>,
    vendor_code: Option<String>,
}

impl From<Code> for PositionFailure {
    fn from(code: Code) -> Self {
        Self {
            code,
            retry_after_ms: None,
            vendor_code: None,
        }
    }
}

impl PositionFailure {
    pub(super) fn submit(refusal: Refusal) -> Self {
        let code = match refusal.code.as_str() {
            crate::routing::ROUTE_UNAVAILABLE => Code::RouteUnavailable,
            "queue_full" => Code::QueueFull,
            "lane_paused" => Code::LanePaused,
            "unsupported"
                if refusal.detail.members.get("field").and_then(Value::as_str)
                    == Some("input.size") =>
            {
                Code::UnsupportedAspect
            }
            "call_closed" => Code::TimedOut,
            _ => Code::InternalError,
        };
        Self {
            retry_after_ms: if matches!(code, Code::RouteUnavailable | Code::QueueFull) {
                refusal.detail.retry_after_ms
            } else {
                None
            },
            ..code.into()
        }
    }

    pub(super) fn select(refusal: Refusal, has_format: bool) -> Self {
        let get = |key| refusal.detail.members.get(key).and_then(Value::as_str);
        if has_format
            && (matches!(
                (get("routing_code"), get("field")),
                (
                    Some("invalid_requirements"),
                    Some("format" | "requirements.format")
                )
            ) || matches!(
                (get("routing_code"), get("filter")),
                (Some("no_engine"), Some("requirements"))
            ))
        {
            Code::NoEngineForFormat.into()
        } else {
            Self {
                retry_after_ms: refusal.detail.retry_after_ms,
                ..Code::RouteUnavailable.into()
            }
        }
    }

    pub(super) fn job(job: &ToolJobSnapshot) -> Self {
        let Some(failure) = &job.status.failure else {
            return Code::InternalError.into();
        };
        let code = match failure.code.as_str() {
            "vendor_rate_limited" | "vendor_unavailable" => Code::VendorUnavailable,
            "vendor_refused" => Code::VendorRefused,
            "vendor_billing" => Code::VendorBilling,
            "credential_invalid" => Code::EngineUnavailable,
            "vendor_malformed_reply" | "engine_empty_result" => Code::BadOutput,
            _ => Code::InternalError,
        };
        Self {
            code,
            retry_after_ms: (code == Code::VendorUnavailable)
                .then_some(failure.retry_after_ms)
                .flatten(),
            vendor_code: matches!(
                code,
                Code::VendorUnavailable
                    | Code::VendorRefused
                    | Code::VendorBilling
                    | Code::EngineUnavailable
            )
            .then(|| job.reply.provider_code.clone())
            .flatten(),
        }
    }
}

#[derive(Clone, Copy, Default)]
pub(in crate::service) struct Spend {
    pub billed_images: usize,
    pub pending_images: usize,
}

#[derive(Serialize)]
struct FailureLine<'a> {
    position: usize,
    code: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    retry_after_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    vendor_code: Option<&'a str>,
}

pub(in crate::service) struct ImageError(pub ErrorBody);

impl From<Code> for ImageError {
    fn from(code: Code) -> Self {
        Self::new(&code.into(), &[], Spend::default())
    }
}

impl From<PositionFailure> for ImageError {
    fn from(failure: PositionFailure) -> Self {
        Self::new(&failure, &[], Spend::default())
    }
}

impl ImageError {
    /// Call when no image was delivered. Failures are in image order.
    pub(in crate::service) fn undelivered(failures: &[PositionFailure], spend: Spend) -> Self {
        let first = failures
            .iter()
            .find(|f| f.code == Code::ReplyTooLarge)
            .or_else(|| failures.first());
        Self::new(
            first.unwrap_or(&Code::InternalError.into()),
            failures,
            spend,
        )
    }

    fn new(top: &PositionFailure, failures: &[PositionFailure], spend: Spend) -> Self {
        let retryable =
            top.code.retryable() && spend.billed_images == 0 && spend.pending_images == 0;
        let mut detail = json!({"retryable": retryable});
        if !failures.is_empty() {
            detail["failures"] = json!(failures
                .iter()
                .enumerate()
                .map(|(index, failure)| FailureLine {
                    position: index + 1,
                    code: failure.code.as_str(),
                    retry_after_ms: failure.retry_after_ms,
                    vendor_code: failure.vendor_code.as_deref(),
                })
                .collect::<Vec<_>>());
        }
        if spend.billed_images != 0 {
            detail["billed_images"] = spend.billed_images.into();
        }
        if spend.pending_images != 0 {
            detail["pending_images"] = spend.pending_images.into();
        }
        if let Some(hint) = top.retry_after_ms.filter(|_| retryable) {
            detail["retry_after_ms"] = hint.into();
        }
        let mut message = top.code.message().to_owned();
        if let Some(code) = &top.vendor_code {
            message.push_str(&format!(" Vendor code: {code}."));
        }
        message.push_str(if spend.pending_images != 0 {
            " Images are still pending and may be charged. Trying again starts a new purchase."
        } else if spend.billed_images != 0 {
            " Images were billed. Trying again starts a new purchase."
        } else if retryable {
            " Trying again may help."
        } else {
            " Don't retry the same request."
        });
        Self(ErrorBody::new(top.code.as_str(), message).with_detail(detail))
    }
}
