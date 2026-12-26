use super::*;
use crate::{
    peers::voice_call_delivery::{self, NoticeRecord, Outcome, Request},
    service::routing_transport::ROUTE_OPEN_BUDGET,
};
use colliculus_core::realtime::EndCoordination;

const KEEP_FOR_MS: u64 = 24 * 60 * 60 * 1_000;
const RETRY_FIRST_MS: u64 = 5_000;
const RETRY_MAX_MS: u64 = 30 * 60 * 1_000;
const CLOCK_TICK: Duration = Duration::from_secs(30);

fn card_id(send_id: &str) -> String {
    format!("{}-card", send_id.trim_end_matches("-end"))
}

fn retry_pause(attempts: u32) -> u64 {
    RETRY_FIRST_MS
        .saturating_mul(1 << attempts.min(16))
        .min(RETRY_MAX_MS)
}

impl Calls {
    pub(in crate::realtime::calls) async fn call_delivery_route(&self) -> Route {
        let Some(peer) = self
            .front
            .as_ref()
            .and_then(|front| front.call_delivery.as_ref())
        else {
            return Route::Direct;
        };
        tokio::time::timeout(ROUTE_OPEN_BUDGET, peer.discover())
            .await
            .unwrap_or(Route::Wait)
    }

    pub(in crate::realtime::calls) async fn deferred_call_words(
        &self,
        name: &str,
    ) -> Option<String> {
        matches!(self.call_delivery_route().await, Route::Coordinate(_)).then(|| format!(
            "That request didn't reach {name} yet. It's in the notes of this call, which {name} gets as soon as it can work again."
        ))
    }

    pub(super) async fn coordinate_end_message(
        &self,
        record: &Record,
        mut message: EndMessage,
        route: Route,
    ) {
        let send_id = end_send_id(record, 1);
        let card_id = card_id(&send_id);
        let expires_at = record.usage.finished_at_ms.saturating_add(KEEP_FOR_MS);
        let mut initial_route = None;
        if !matches!(message.delivery, EndDelivery::Coordinated(_)) && self.now() < expires_at {
            let card_written = lease_pending(record)
                && self
                    .write_coordinated_card(record, &message, &card_id)
                    .await;
            message.delivery = EndDelivery::Coordinated(EndCoordination {
                card_written,
                ..EndCoordination::default()
            });
            initial_route = Some(route);
        }
        // Start the handover first when a route is ready, but do not wait for
        // its acknowledgement (or any retry) to let the call's permission go.
        tokio::join!(
            biased;
            self.coordinate_until_done(record, message, initial_route, expires_at, send_id, card_id),
            self.finish_end_lease(record),
        );
    }

    async fn write_coordinated_card(
        &self,
        record: &Record,
        message: &EndMessage,
        key: &str,
    ) -> bool {
        let Some(front) = &self.front else {
            return false;
        };
        let Ok(card) = serde_json::from_value::<NoticeBody>(message.card.clone()) else {
            return false;
        };
        let lookup = front.directory.locate_head(agent_id(record));
        let Ok(Ok(Some(target))) = tokio::time::timeout(ROUTE_OPEN_BUDGET, lookup).await else {
            return false;
        };
        write_call_record(
            Some(&front.notice_display),
            &target,
            call_id(record),
            key,
            &card,
        )
        .await
    }

    async fn coordinate_until_done(
        &self,
        record: &Record,
        mut message: EndMessage,
        mut initial_route: Option<Route>,
        expires_at: u64,
        send_id: String,
        card_id: String,
    ) {
        loop {
            let now = self.now();
            if now >= expires_at {
                self.delete_end_message(record).await;
                tracing::warn!(send_id, code = "expired", "voice call handover expired");
                return;
            }
            let EndDelivery::Coordinated(state) = &mut message.delivery else {
                return;
            };
            let due = state.next_at_ms.min(expires_at);
            if now < due {
                // Recheck the injected wall clock after sleep or clock changes.
                tokio::time::sleep(Duration::from_millis(due - now).min(CLOCK_TICK)).await;
                continue;
            }
            let route = match initial_route.take() {
                Some(route) => route,
                None => self.call_delivery_route().await,
            };
            if self.now() >= expires_at {
                continue;
            }
            let card_written = state.card_written;
            let pause = retry_pause(state.attempts);
            let next_at_ms = self.now().saturating_add(pause);
            // Even a restart with no reply must keep the retry's delay and
            // use the same choice of card pointer.
            state.next_at_ms = next_at_ms;
            state.attempts = state.attempts.saturating_add(1);
            if !self.save_end_message(record, &message).await {
                return;
            }
            let outcome = match route {
                Route::Coordinate(module) => {
                    let request = Request {
                        agent_id: agent_id(record).into(),
                        call_id: call_id(record).into(),
                        notice_record: card_written.then(|| NoticeRecord {
                            id: card_id.clone(),
                            writer: "colliculus".into(),
                        }),
                        said_at_ms: record.usage.finished_at_ms,
                        send_id: send_id.clone(),
                        text: message.text.clone(),
                    };
                    self.handover(&module, request, expires_at).await
                }
                Route::Wait | Route::Direct => Outcome::Retry,
            };
            match outcome {
                Outcome::Retry => {
                    // When the operation took time, leave the full pause
                    // after the reply or timeout, not just after the send.
                    let after_reply = self.now().saturating_add(pause);
                    if after_reply > next_at_ms {
                        let EndDelivery::Coordinated(state) = &mut message.delivery else {
                            return;
                        };
                        state.next_at_ms = after_reply;
                        if !self.save_end_message(record, &message).await {
                            return;
                        }
                    }
                }
                finished => {
                    self.delete_end_message(record).await;
                    match finished {
                        Outcome::Final(code) => {
                            tracing::warn!(send_id, code, "voice call handover refused")
                        }
                        Outcome::Rejected(code) => {
                            tracing::error!(send_id, code, "voice call handover rejected")
                        }
                        _ => {}
                    }
                    return;
                }
            }
        }
    }

    async fn handover(&self, module: &str, request: Request, expires_at: u64) -> Outcome {
        let Some(peer) = self
            .front
            .as_ref()
            .and_then(|front| front.call_delivery.as_ref())
        else {
            return Outcome::Retry;
        };
        let Ok(params) = serde_json::to_value(request) else {
            return Outcome::Retry;
        };
        let left = Duration::from_millis(expires_at.saturating_sub(self.now()));
        if left.is_zero() {
            return Outcome::Retry;
        }
        match tokio::time::timeout(left.min(STEP_MAX), peer.deliver(module, params)).await {
            Ok(reply) => voice_call_delivery::outcome(reply),
            Err(_) => Outcome::Retry,
        }
    }
}
