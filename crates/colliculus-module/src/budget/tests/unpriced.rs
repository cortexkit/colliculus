//! Questions about work whose price isn't known.

use super::*;
use colliculus_core::{
    budget::LiveHold,
    clock::{Clock, SystemClock},
    jobs::PendingKey,
    store::Store,
};
use cortexkit_role_media::errors::Refusal;
use serde_json::{json, Value};

const UNPRICED: &str = BUDGET_UNPRICED_CAPABILITY;
const EXTEND: &str = BUDGET_UNPRICED_EXTEND_CAPABILITY;

fn recorded(name: &str) -> Value {
    serde_json::from_slice(&std::fs::read(vectors().join(name)).unwrap()).unwrap()
}

fn vectors() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors/astrocyte-budget-unpriced-v1")
}

fn unknown(id: &str) -> SpendCheck {
    Attribution::default().request(id.into(), None, None)
}

fn pending(card: &str) -> Verdict {
    Verdict::Pending {
        limit: limit(),
        card_id: card.into(),
    }
}

fn hold(id: &str) -> Verdict {
    Verdict::allow_with_hold(id, 500_000)
}

/// Each question's id, whether it carried an estimate, and the hold it extends.
fn questions(fake: &Fake) -> Vec<(String, Option<u64>, Option<String>)> {
    fake.asked()
        .iter()
        .map(|asked| {
            assert!(!asked["est_cost_nanos"].is_null() || asked.get("est_cost_nanos").is_none());
            (
                asked["request_id"].as_str().unwrap().to_owned(),
                asked["est_cost_nanos"].as_u64(),
                asked["hold_id"].as_str().map(str::to_owned),
            )
        })
        .collect()
}

fn question(
    id: &str,
    estimate: Option<u64>,
    hold: Option<&str>,
) -> (String, Option<u64>, Option<String>) {
    (id.to_owned(), estimate, hold.map(str::to_owned))
}

async fn released(fake: &Fake, holds: &[&str]) {
    // A dropped hold is released by a task of its own.
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    assert_eq!(*fake.releases.lock().unwrap(), holds);
}

#[tokio::test]
async fn the_spending_trackers_recorded_answers_read_as_they_were_meant() {
    use sha2::{Digest, Sha256};
    let sums = std::fs::read_to_string(vectors().join("SHA256SUMS")).unwrap();
    for line in sums.lines() {
        let (sum, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(vectors().join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), sum, "{name}");
    }

    let fake = Fake::new([
        Answer::Raw(recorded("allow-with-hold.json")["reply"].take()),
        Answer::Raw(recorded("allow-repeat.json")["reply"].take()),
        Answer::Raw(recorded("refuse-at-limit.json")["reply"].take()),
        Answer::Raw(recorded("pending-at-limit.json")["reply"].take()),
    ])
    .taking_unpriced();
    let client = fake.client();
    let check = || client.check(unknown("example-lookup"));
    for _ in 0..2 {
        assert_eq!(
            check().await.unwrap(),
            Approval::Allowed(Some(Hold::legacy("example-hold")))
        );
    }
    let refused = reached(check().await.unwrap_err());
    assert_eq!(refused.limit.limit_nanos, 5_000_000_000);
    assert_eq!(refused.card_id, None);
    assert_eq!(
        reached(check().await.unwrap_err()).card_id.as_deref(),
        Some("example-card")
    );

    for name in [
        "malformed-added-estimate.json",
        "malformed-hold-id.json",
        "malformed-max-cost.json",
        "malformed-media.json",
        "malformed-null-estimate.json",
    ] {
        let error = PeerError::Refused(recorded(name)["reply"].take());
        assert_eq!(
            decode_verdict(Err(error)).unwrap_err(),
            Unanswered::Refused {
                code: "malformed".into(),
                causes: None,
            },
            "{name}"
        );
    }
}

#[tokio::test]
async fn a_question_without_an_estimate_has_exactly_the_recorded_members() {
    let fake = Fake::new([Verdict::allow()]).taking_unpriced();
    let scope = Attribution {
        project_id: Some("pj-example".into()),
        ..Default::default()
    };
    fake.client()
        .check(scope.request("example-lookup".into(), None, None))
        .await
        .unwrap();
    let mut wire: Value = serde_json::from_slice(&fake.wire.lock().unwrap()[0]).unwrap();
    assert_eq!(wire["params"]["kind"], "media");
    wire["params"]["kind"] = json!("embedding");
    assert_eq!(wire, recorded("allow-with-hold.json")["request"]);
}

/// Every line the budget client logs: level, message and what it says is missing.
#[derive(Clone, Default)]
struct Lines(Arc<Mutex<Vec<String>>>);

impl<S: tracing::Subscriber> Layer<S> for Lines {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        struct Text(String);
        impl tracing::field::Visit for Text {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0 += &format!(" {}={value:?}", field.name());
            }
        }
        if event.metadata().target() == "colliculus_core::budget" {
            let mut text = Text(event.metadata().level().to_string());
            event.record(&mut text);
            self.0.lock().unwrap().push(text.0);
        }
    }
}

#[tokio::test]
async fn an_owner_without_the_capability_is_no_outage_and_is_named_once() {
    if !crate::logging::tests::in_fresh_process(
        "budget::tests::unpriced::an_owner_without_the_capability_is_no_outage_and_is_named_once",
    ) {
        return;
    }
    // This owner takes no unpriced question, and logs when its route is opened.
    let owner = Arc::new(Ordered {
        log: Mutex::default(),
        answers: Mutex::new([Ok(Verdict::allow())].into()),
    });
    let client = Budget::new(owner.clone());
    let lines = Lines::default();
    let _logs =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(lines.clone()));
    for id in ["first", "second"] {
        assert_eq!(
            client.check(unknown(id)).await.unwrap(),
            Approval::Unsupported
        );
    }
    assert_eq!(
        client.check(priced("third")).await.unwrap(),
        Approval::Allowed(None)
    );
    assert_eq!(*owner.log.lock().unwrap(), ["warm", "verdict"]);
    // An outage would have logged its own line, and its end another.
    let lines = lines.0.lock().unwrap().clone();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].starts_with("WARN") && lines[0].contains(UNPRICED));

    let fake = Fake::new([Verdict::allow()]);
    assert_eq!(
        fake.client().check(unknown("unsent")).await.unwrap(),
        Approval::Unsupported
    );
    assert!(fake.wire.lock().unwrap().is_empty());
}

fn open(path: &std::path::Path) -> Mutex<Store> {
    let mut store = Store::open(path).unwrap();
    crate::service::migrate(&mut store).unwrap();
    Mutex::new(store)
}

/// Starts the same live work, whose minute costs `minute` now.
async fn start(
    store: &Mutex<Store>,
    client: &Budget,
    minute: Option<u64>,
) -> Result<LiveHold, Refusal> {
    let scope = Attribution::default();
    let key = PendingKey::live("fixture", "reader", None, "model").unwrap();
    let check = scope.request(colliculus_core::budget::mint_request_id(), minute, None);
    let clock: &dyn Clock = &SystemClock;
    key.start_live(
        store,
        clock,
        client,
        check,
        tokio::time::Instant::now() + colliculus_core::budget::LIVE_START_WAIT,
    )
    .await
}

#[tokio::test]
async fn live_work_repeats_its_first_question_and_extends_at_the_current_price() {
    for restart in [false, true] {
        for (first, later) in [(None, Some(41)), (Some(41), None)] {
            let fake = Fake::new([
                pending("open-card"),
                pending("open-card"),
                hold("live-hold"),
                hold("live-hold"),
            ])
            .taking_unpriced();
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("media.sqlite");
            let mut store = open(&path);
            let mut client = fake.client();
            let blocked = |result: Result<LiveHold, Refusal>| {
                let Err(error) = result else {
                    panic!("the open card was skipped");
                };
                assert_eq!(error.detail.members["card_id"], "open-card");
            };
            blocked(start(&store, &client, first).await);
            if restart {
                store = open(&path);
                client = fake.client();
            }
            blocked(start(&store, &client, later).await);
            let mut live = start(&store, &client, later).await.unwrap();
            live.admitted(0);
            live.extend(30_000).await.unwrap();

            let asked = questions(&fake);
            let base = asked[0].0.clone();
            assert_eq!(
                asked,
                [
                    question(&base, first, None),
                    question(&base, first, None),
                    question(&base, first, None),
                    question(&format!("{base}:minute-1"), later, Some("live-hold")),
                ],
                "restart={restart}"
            );
            assert_eq!(live.usage_id(), Some(base.as_str()));
            live.release().await;
            released(&fake, &["live-hold"]).await;
        }
    }
}

#[tokio::test]
async fn an_unpriced_minute_extends_a_hold_placed_without_an_estimate() {
    let fake = Fake::new([hold("live-hold"), hold("live-hold")]).taking_unpriced();
    let mut live = LiveHold::start(&fake.client(), unknown("base"), None)
        .await
        .unwrap();
    live.admitted(0);
    live.extend(30_000).await.unwrap();
    assert_eq!(
        questions(&fake),
        [
            question("base", None, None),
            question("base:minute-1", None, Some("live-hold")),
        ]
    );
    live.release().await;
    released(&fake, &["live-hold"]).await;
}

#[tokio::test(start_paused = true)]
async fn without_the_extension_capability_each_minute_gets_a_hold_that_ends_with_it() {
    if !crate::logging::tests::in_fresh_process("budget::tests::unpriced::without_the_extension_capability_each_minute_gets_a_hold_that_ends_with_it") {
        return;
    }
    for ending in [Verdict::Refuse { limit: limit() }, pending("minute-card")] {
        let fake = Fake::new([
            hold("live-hold").into(),
            hold("first-minute").into(),
            hold("second-minute").into(),
            ending.into(),
            Answer::Slow,
        ]);
        *fake.capabilities.lock().unwrap() = vec![UNPRICED];
        let client = fake.client();
        let lines = Lines::default();
        let _logs =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(lines.clone()));
        let mut live = LiveHold::start(&client, unknown("base"), None)
            .await
            .unwrap();
        live.admitted(0);
        assert!(live.extend(30_000).await.unwrap().is_none());
        released(&fake, &[]).await;
        live.extend(90_000).await.unwrap();
        released(&fake, &[]).await;
        assert!(!live.due(119_999));
        assert!(live.due(120_000));
        live.extend(120_000).await.unwrap();
        released(&fake, &["first-minute"]).await;
        // Usage still settles the hold the work started with.
        assert_eq!(live.usage_id(), Some("base"));
        live.extend(150_000).await.unwrap();
        released(&fake, &["first-minute"]).await;
        let started = tokio::time::Instant::now();
        assert_eq!(
            reached(live.extend(180_000).await.unwrap_err()).limit,
            limit()
        );
        assert_eq!(started.elapsed(), BOUND);
        live.release().await;
        released(&fake, &["first-minute", "second-minute", "live-hold"]).await;
        assert_eq!(
            questions(&fake),
            [
                question("base", None, None),
                question("base:minute-1", None, None),
                question("base:minute-2", None, None),
                question("base:minute-3", None, None),
                question("base:minute-3", None, None),
            ]
        );
        let lines = lines.0.lock().unwrap().clone();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].contains(EXTEND));
    }
}

#[tokio::test]
async fn the_last_minutes_own_hold_is_released_with_the_work() {
    for dropped in [false, true] {
        let fake = Fake::new([hold("live-hold"), hold("minute")]);
        *fake.capabilities.lock().unwrap() = vec![UNPRICED];
        let mut live = LiveHold::start(&fake.client(), unknown("base"), None)
            .await
            .unwrap();
        live.admitted(0);
        live.extend(30_000).await.unwrap();
        if dropped {
            // A call whose record owns the main hold only drops this guard.
            assert_eq!(live.take_hold(), Some(Hold::legacy("live-hold")));
            drop(live);
            released(&fake, &["minute"]).await;
        } else {
            live.release().await;
            released(&fake, &["minute", "live-hold"]).await;
        }
    }
}

#[tokio::test]
async fn an_owner_that_takes_no_unpriced_question_leaves_the_hold_in_place() {
    // The work waited on a card with a known price, which was then withdrawn.
    let fake = Fake::new([pending("open-card"), hold("live-hold")]);
    let client = fake.client();
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir.path().join("media.sqlite"));
    assert!(start(&store, &client, Some(41)).await.is_err());
    let mut live = start(&store, &client, None).await.unwrap();
    live.admitted(0);
    live.extend(30_000).await.unwrap();
    assert_eq!(fake.asked().len(), 2);
    released(&fake, &[]).await;
    live.release().await;
    released(&fake, &["live-hold"]).await;
}
