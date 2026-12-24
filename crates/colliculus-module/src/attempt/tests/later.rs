//! Reports that routing answers with "can't tell yet whether you may report".

use super::*;
use crate::peers::{PeerError, PeerTransport, RoutingClient};
use std::collections::VecDeque;

const RETRY_MS: u64 = 5_000;

fn later(retry_after_s: Option<u64>) -> Value {
    let detail = retry_after_s.map_or(json!({}), |seconds| json!({"retry_after_s":seconds}));
    json!({"code":"account_selection_unavailable","message":"fixture refusal","detail":detail})
}

fn never() -> Value {
    json!({"code":"account_not_authorized","message":"fixture refusal","detail":{}})
}

/// The refusals still to answer, by kind of report.
type Refusals = Vec<(&'static str, VecDeque<Value>)>;

/// Refuses the first reports of a kind as scripted, and keeps every try with
/// its answer.
#[derive(Clone)]
struct Route {
    inner: RoutingPeerFake,
    refusals: Arc<Mutex<Refusals>>,
    tries: Arc<Mutex<Vec<(Value, bool)>>>,
}

#[async_trait]
impl PeerTransport for Route {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        if method == "route.account_observe" {
            let refusal = self
                .refusals
                .lock()
                .unwrap()
                .iter_mut()
                .find(|(kind, _)| params["kind"] == *kind)
                .and_then(|(_, refusals)| refusals.pop_front());
            self.tries
                .lock()
                .unwrap()
                .push((params.clone(), refusal.is_none()));
            if let Some(refusal) = refusal {
                return Err(PeerError::Refused(refusal));
            }
        }
        self.inner.call(method, params).await
    }
}

impl Route {
    fn tries(&self) -> Vec<(String, bool)> {
        let tries = self.tries.lock().unwrap();
        tries
            .iter()
            .map(|(report, taken)| (report["kind"].as_str().unwrap().to_owned(), *taken))
            .collect()
    }

    fn check(&self, expected: &[(&str, bool)]) {
        let expected: Vec<_> = expected
            .iter()
            .map(|(kind, taken)| ((*kind).to_owned(), *taken))
            .collect();
        assert_eq!(self.tries(), expected);
        // A report keeps its event id and its whole body, and arrives once.
        let tries = self.tries.lock().unwrap();
        for (report, _) in tries.iter() {
            let same = tries
                .iter()
                .filter(|(other, _)| other["kind"] == report["kind"]);
            assert!(same.clone().all(|(other, _)| other == report));
            assert!(same.filter(|(_, taken)| *taken).count() <= 1);
        }
    }
}

async fn fixture(
    served: bool,
    refusals: Vec<(&'static str, Vec<Value>)>,
) -> (Fixture, Arc<ScriptedEngine>, Route) {
    let engine = Arc::new(ScriptedEngine::new());
    engine.script_engine(
        "fixture-model",
        Script::new(vec![if served {
            ScriptStep::Output(transcript("answer"))
        } else {
            ScriptStep::Pause
        }]),
    );
    let refusals = refusals
        .into_iter()
        .map(|(kind, refusals)| (kind, refusals.into()))
        .collect();
    let mut route = None;
    let fixture = Fixture::with_options(
        if served {
            engine.clone()
        } else {
            Arc::new(ClassifiedEngine(
                ClassifiedOutcome::CredentialInvalid,
                Some("invalid_api_key".into()),
                None,
            ))
        },
        "openai",
        Config {
            renewal_retry_ms: RETRY_MS,
            ..Config::default()
        },
        FixtureOptions {
            declared: true,
            ..FixtureOptions::default()
        },
        |inner| {
            inner.success_observations(true, FailureObservationBehavior::Answer);
            let wire = Route {
                inner,
                refusals: Arc::new(Mutex::new(refusals)),
                tries: Arc::default(),
            };
            route = Some(wire.clone());
            RoutingClient::new(Arc::new(wire))
        },
    )
    .await;
    (fixture, engine, route.unwrap())
}

async fn advance(f: &Fixture, ms: u64) {
    f.peer.advance_clock(ms);
    let now = f.peer.now_ms();
    f.services.routing.fire_timer(now).await.unwrap();
    f.services.jobs.fire_timer(now).await.unwrap();
    f.settle().await;
}

const START: &str = "admission_started";
const FAILED: &str = "credential_refused";
const SERVED: &str = "attempt";
const FINISH: &str = "run_finished";

#[tokio::test]
async fn a_failed_jobs_reports_survive_and_keep_their_order_without_holding_the_job() {
    let (f, _, route) = fixture(
        false,
        vec![
            (START, vec![later(Some(3))]),
            (FAILED, vec![later(None)]),
            (FINISH, vec![later(Some(2))]),
        ],
    )
    .await;
    let id = f.submit().await;
    f.settle().await;
    // The job went on and ended although routing has not taken its start.
    assert_eq!(
        f.status(&id).await.failure.unwrap().code,
        "credential_invalid"
    );
    route.check(&[(START, false)]);
    advance(&f, 2_999).await;
    route.check(&[(START, false)]);
    advance(&f, 1).await;
    route.check(&[(START, false), (START, true), (FAILED, false)]);
    advance(&f, RETRY_MS - 1).await;
    assert_eq!(route.tries().len(), 3);
    advance(&f, 1).await;
    let mut expected = vec![
        (START, false),
        (START, true),
        (FAILED, false),
        (FAILED, true),
        (FINISH, false),
    ];
    route.check(&expected);
    advance(&f, 1_999).await;
    route.check(&expected);
    advance(&f, 1).await;
    expected.push((FINISH, true));
    route.check(&expected);
    for _ in 0..5 {
        advance(&f, RETRY_MS).await;
    }
    route.check(&expected);
}

#[tokio::test]
async fn a_finished_jobs_success_report_goes_before_its_finish() {
    let (f, engine, route) = fixture(
        true,
        vec![(START, vec![later(None)]), (SERVED, vec![later(None)])],
    )
    .await;
    let id = f.submit().await;
    f.settle().await;
    assert_eq!(engine.engine_inputs("fixture-model").len(), 1);
    assert_eq!(f.status(&id).await.status.as_str(), "done");
    route.check(&[(START, false)]);
    advance(&f, RETRY_MS).await;
    route.check(&[(START, false), (START, true), (SERVED, false)]);
    advance(&f, RETRY_MS).await;
    route.check(&[
        (START, false),
        (START, true),
        (SERVED, false),
        (SERVED, true),
        (FINISH, true),
    ]);
}

#[tokio::test]
async fn a_final_refusal_ends_the_repeating_and_the_lease_bounds_it() {
    let (f, _, route) = fixture(
        false,
        vec![
            (START, vec![later(None), never()]),
            (FAILED, vec![later(None), never()]),
        ],
    )
    .await;
    f.submit().await;
    f.settle().await;
    advance(&f, RETRY_MS).await;
    advance(&f, RETRY_MS).await;
    let expected = [
        (START, false),
        (START, false),
        (FAILED, false),
        (FAILED, false),
        (FINISH, true),
    ];
    route.check(&expected);
    advance(&f, 10 * RETRY_MS).await;
    route.check(&expected);

    // Routing never comes round. When the permission runs out, the failure
    // report behind the start and the finish still get one try each.
    let (f, _, route) = fixture(false, vec![(START, vec![later(None); 20])]).await;
    f.peer.set_admission_ttl_ms(2 * RETRY_MS + 1);
    f.submit().await;
    f.settle().await;
    advance(&f, RETRY_MS).await;
    advance(&f, RETRY_MS).await;
    route.check(&[(START, false); 3]);
    advance(&f, 1).await;
    let expected = [
        (START, false),
        (START, false),
        (START, false),
        (FAILED, true),
        (FINISH, true),
    ];
    route.check(&expected);
    advance(&f, 10 * RETRY_MS).await;
    route.check(&expected);
}
