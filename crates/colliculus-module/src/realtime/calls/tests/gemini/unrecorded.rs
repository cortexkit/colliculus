//! A call that routing admitted but whose record could not be written.

use super::{
    super::*,
    front::request,
    token::{allow, TokenFixture},
};
use crate::{
    budget::tests::Fake as BudgetFake,
    peers::{fake::RoutingPeerFake, PeerError, PeerTransport, RoutingClient},
};
use std::collections::VecDeque;

struct Route {
    delegate: RoutingPeerFake,
    refusals: Mutex<VecDeque<Value>>,
    finishes: Mutex<Vec<Value>>,
}

#[async_trait]
impl PeerTransport for Route {
    async fn call(&self, method: &str, body: Value) -> Result<Vec<u8>, PeerError> {
        if body["kind"] == "run_finished" {
            self.finishes.lock().unwrap().push(body.clone());
            if let Some(refusal) = self.refusals.lock().unwrap().pop_front() {
                return Err(PeerError::Refused(refusal));
            }
        }
        self.delegate.call(method, body).await
    }
}

#[tokio::test(start_paused = true)]
async fn its_admission_is_released_even_if_routing_cannot_take_the_report_yet() {
    let later = |detail: Value| json!({"code":"account_selection_unavailable","message":"fixture refusal","detail":detail});
    for (refusals, sent_at_ms) in [
        // The usual wait, then the time that routing names.
        (
            vec![later(json!({})), later(json!({"retry_after_s":7}))],
            vec![0, 1_000, 8_000],
        ),
        (
            vec![
                later(json!({})),
                json!({"code":"account_not_authorized","message":"fixture refusal","detail":{}}),
            ],
            vec![0, 1_000],
        ),
    ] {
        let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
        let route = Arc::new(Route {
            delegate: RoutingPeerFake::new(f.f.routing.clone()),
            refusals: Mutex::new(refusals.into()),
            finishes: Mutex::default(),
        });
        let inputs = &mut Arc::get_mut(&mut f.f.calls).unwrap().inputs;
        inputs.routing = Arc::new(RoutingClient::new(route.clone()));
        inputs.config.renewal_retry_ms = 1_000;
        inputs
            .store
            .lock()
            .unwrap()
            .connection()
            .execute_batch(
                "CREATE TRIGGER reject_calls BEFORE INSERT ON realtime_records \
                 BEGIN SELECT RAISE(FAIL, 'fixture failure'); END;",
            )
            .unwrap();
        let begun = tokio::time::Instant::now();
        let error = f.token(request()).await.unwrap_err();
        assert_eq!(error.code, "storage_unavailable");
        assert!(begun.elapsed() < Duration::from_millis(100));
        assert_eq!(f.lane.in_use(), 0);
        for (index, at) in sent_at_ms.iter().enumerate() {
            let at = begun + Duration::from_millis(*at);
            tokio::time::sleep_until(at - Duration::from_millis(1)).await;
            assert_eq!(route.finishes.lock().unwrap().len(), index.max(1));
            tokio::time::sleep_until(at + Duration::from_millis(1)).await;
            assert_eq!(route.finishes.lock().unwrap().len(), index + 1);
        }
        tokio::time::sleep(Duration::from_secs(60)).await;
        let finishes = route.finishes.lock().unwrap().clone();
        assert_eq!(finishes.len(), sent_at_ms.len());
        assert!(finishes.iter().all(|finish| *finish == finishes[0]));
        assert!(finishes[0]["event_id"]
            .as_str()
            .unwrap()
            .ends_with("/finished"));
        f.f.calls.shutdown().await;
    }
}
