use super::{
    peers::{step, STEP},
    Arguments, Cancel, Code, ImageError, Subject,
};
use crate::peers::{PeerError, PeerTransport};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use tokio::time::{sleep_until, timeout, timeout_at, Instant};

const EXPIRY: Duration = Duration::from_secs(300);
const AWAIT_LIMIT: Duration = Duration::from_secs(120);
const POLL_DELAY: Duration = Duration::from_millis(250);

pub(super) struct Card {
    route: Arc<dyn PeerTransport>,
    id: String,
    filed: Instant,
    presence: bool,
    settled: bool,
}

fn request(subject: &Subject, args: &Arguments, presence: bool, no_answer: bool) -> Value {
    let prompt: String = args.prompt.chars().take(300).collect();
    let mut params = json!({
        "kind": "consent",
        "title": "Approve image generation",
        "prompt": format!("Allow Alfonso {} to make {} {}?", subject.agent, args.count, if args.count == 1 { "image" } else { "images" }),
        "options": [
            {"id":"allow_once","label":"Allow once","effect":"grant"},
            {"id":"deny","label":"Decline","effect":"decline"}
        ],
        "default": "deny",
        "expires_in_ms": EXPIRY.as_millis() as u64,
        "urgency": "normal",
        "on_expiry": "deny",
        "material_damage": true,
        "late_execution": "notify_only",
        "target": {"kind":"image","label":"Image generation"},
        "scope": {"operation":super::NAME},
        "facts": [{"label":"Prompt","value":prompt}, {"label":"Cost","value":"Making images costs money."}]
    });
    if presence {
        params["require_presence"] = true.into();
    }
    if no_answer {
        params["no_answer"] = "No images will be made or charged.".into();
    }
    params
}

#[derive(Deserialize)]
struct Envelope<T> {
    result: T,
}

#[derive(Deserialize)]
struct Filed {
    elicitation_id: String,
}

#[derive(Deserialize)]
struct Record {
    elicitation_id: String,
    state: String,
    answered_choice_id: Option<String>,
    presence: Option<String>,
}

impl Card {
    pub(super) async fn file(
        route: Arc<dyn PeerTransport>,
        deadline: Instant,
        cancelled: &Cancel,
        subject: &Subject,
        args: &Arguments,
        presence: bool,
        no_answer: bool,
    ) -> Result<Self, ImageError> {
        let filed = Instant::now();
        let until = (filed + STEP).min(deadline);
        let params = request(subject, args, presence, no_answer);
        // If a caller cancels during filing, keep the short read alive. A card
        // ID arriving after that cancel still has to be withdrawn.
        let file = async move {
            let result = timeout_at(until, route.call("consent.request", params))
                .await
                .map_err(|_| PeerError::Unavailable)??;
            let id = serde_json::from_slice::<Envelope<Filed>>(&result)
                .map_err(|_| PeerError::InvalidReply)?
                .result
                .elicitation_id;
            if id.is_empty() {
                return Err(PeerError::InvalidReply);
            }
            Ok(Self {
                route,
                id,
                filed,
                presence,
                settled: false,
            })
        };
        step(
            deadline,
            cancelled,
            Code::ApprovalUnavailable,
            Code::ApprovalUnavailable,
            async {
                tokio::spawn(file)
                    .await
                    .map_err(|_| PeerError::Unavailable)?
            },
        )
        .await
    }

    pub(super) async fn approve(mut self, cancelled: &Cancel) -> Result<(), ImageError> {
        let expires = self.filed + EXPIRY;
        let until = expires + STEP;
        let mut get = false;
        loop {
            let now = Instant::now();
            get |= now >= expires;
            let end = if get {
                (now + STEP).min(until)
            } else {
                (now + AWAIT_LIMIT).min(expires)
            };
            let read = if get { "consent.get" } else { "consent.await" };
            let mut params = json!({"elicitation_id": self.id});
            if !get {
                params["timeout_ms"] = ((end - now).as_millis() as u64).into();
            }
            // An await may end pending at its own bound. Give that response a
            // short transport grace without spending the final get window.
            let read_until = if get {
                end
            } else {
                (end + POLL_DELAY).min(until)
            };
            let result = tokio::select! {
                biased;
                _ = cancelled.wait() => return Err(Code::TimedOut.into()),
                _ = sleep_until(until) => return Err(Code::ApprovalUnavailable.into()),
                response = timeout_at(read_until, self.route.call(read, params)) => response,
            };
            let record = result
                .ok()
                .and_then(Result::ok)
                .and_then(|bytes| serde_json::from_slice::<Envelope<Record>>(&bytes).ok())
                .map(|envelope| envelope.result)
                .filter(|record| record.elicitation_id == self.id);
            match record
                .as_ref()
                .map(|record| (record.state.as_str(), record.answered_choice_id.as_deref()))
            {
                Some(("answered", Some("allow_once")))
                    if !self.presence
                        || record.as_ref().unwrap().presence.as_deref() == Some("verified") =>
                {
                    self.settled = true;
                    return Ok(());
                }
                Some(("answered", Some("deny")) | ("expired" | "withdrawn" | "cancelled", _)) => {
                    self.settled = true;
                    return Err(Code::ApprovalDeclined.into());
                }
                Some(("pending", _)) => {}
                _ => get = true,
            }
            tokio::select! {
                biased;
                _ = cancelled.wait() => return Err(Code::TimedOut.into()),
                _ = sleep_until((Instant::now() + POLL_DELAY).min(until)) => {}
            }
        }
    }
}

impl Drop for Card {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        let (route, id) = (self.route.clone(), self.id.clone());
        tokio::spawn(async move {
            let _ = timeout(
                STEP,
                route.call("consent.withdraw", json!({"elicitation_id": id})),
            )
            .await;
        });
    }
}
