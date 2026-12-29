use super::*;

use crate::{
    attempt::{AttemptRunner, RunnerServices},
    catalog::fake::RecordingCatalog,
    peers::fake::{RecordingVault, VaultListReply, VaultReply},
    service::sets::kling_catalog::{self, MODEL as KLING},
    vault::{ListedKey, ScopedCredential, ScopedVault},
};
use colliculus_core::{
    jobs::JobService,
    usage::{Usage, UsageService},
};
use colliculus_engines::{
    engine::{AuthDescriptor, AuthScheme, KeyDescriptor},
    fal::Fal,
};
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, Request, ResponseTemplate,
};

use transcription::{FOREIGN, OWN};

const SQUARE: &str = "iVBORw0KGgoAAAANSUhEUgAAASwAAAEsAQAAAABRBrPYAAAAIklEQVR42u3BMQEAAADCoPVPbQo/oAAAAAAAAAAAAAAAeBkttAABAZVTBAAAAABJRU5ErkJggg==";
const SMALL: &str = "iVBORw0KGgoAAAANSUhEUgAAAAwAAAEsAQAAAADf1W/IAAAAEUlEQVR42mNgGAWjYBQMJAAAA4QAAZ25jTYAAAAASUVORK5CYII=";
const WIDE: &str = "iVBORw0KGgoAAAANSUhEUgAAAu8AAAEsAQAAAABbbGB7AAAAMklEQVR42u3BMQEAAADCoPVPbQwfoAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAOBjb1QAATSSlS0AAAAASUVORK5CYII=";
const CHANGE: &str = "iVBORw0KGgoAAAANSUhEUgAAAS0AAAEsAQAAAAC+xNjmAAAAIklEQVR42u3BMQEAAADCoPVPbQo/oAAAAAAAAAAAAAAAeBkttAABAZVTBAAAAABJRU5ErkJggg==";
const MP4: &[u8] =
    include_bytes!("../../../../../colliculus-engines/tests/fixtures/media/clip.mp4");
const TEXT_VIDEO: &str = "fal-ai/kling-video/v3/pro/text-to-video";

fn square(stored: bool) -> Vec<u8> {
    let mut png = STANDARD.decode(SQUARE).unwrap();
    if stored {
        // A valid tEXt chunk makes the picture large enough to use the job's object path.
        const TEXT_BYTES: u32 = 2 * 1024 * 1024;
        let iend = png.split_off(png.len() - 12);
        png.extend(TEXT_BYTES.to_be_bytes());
        png.extend(b"tEXtComment\0");
        png.resize(png.len() + TEXT_BYTES as usize - b"Comment\0".len(), b'A');
        png.extend(0xbeca_c81bu32.to_be_bytes());
        png.extend(iend);
    }
    png
}

async fn fixture(replies: Vec<Reply>, routed_cap: Option<u64>) -> Fixture {
    let row = kling_catalog::row();
    let f = Fixture::for_engine(row.engine.clone(), true, None, replies);
    f.bindings.write().unwrap()[0].video_reference_count = row.video_reference_count;
    let answer = kling_catalog::answer().await;
    catalog::apply(&f.fake.store.lock().unwrap(), "fal", KLING, &answer).unwrap();
    let mut choice = MediaEngineChoice::new("fal", KLING, false, MediaBilling::PerUse);
    choice.facts = kling_catalog::limits();
    if let Some(cap) = routed_cap {
        choice.facts.insert("limit.input_bytes".into(), json!(cap));
    }
    *f.fake.choices.lock().unwrap() = Some(vec![choice]);
    f.fake.audio.read_capable.store(true, Ordering::SeqCst);
    f
}

fn args(audio: bool) -> Value {
    json!({"action":"generate","kind":"video","provider":"fal","model":KLING,
        "prompt":"The fern sways", "duration_s":5, "audio":audio,"start_image":OWN})
}

#[tokio::test]
async fn media_picture_video_argument_rules_precede_spending() {
    let f = fixture(vec![], None).await;
    for (field, bad) in [
        ("start_image", Value::Null),
        ("start_image", json!(123)),
        ("aspect_ratio", json!("1:1")),
    ] {
        let mut order = args(false);
        order[field] = bad;
        let (error, detail) = f.head("media", order).await;
        assert_eq!(error.as_deref(), Some("invalid_params"), "{detail}");
        assert_eq!(detail["field"], field);
    }
    let mut order = args(false);
    order.as_object_mut().unwrap().remove("start_image");
    let (error, detail) = f.head("media", order).await;
    assert_eq!(error.as_deref(), Some("invalid_params"));
    assert_eq!(detail["field"], "start_image");
    assert!(f.fake.requests.lock().unwrap().is_empty());

    let mut text_engine = f.fake.engine.clone();
    text_engine.model = TEXT_VIDEO.into();
    text_engine.aspect_ratios = Some(vec!["1:1".into()]);
    let other = Fixture::for_engine(text_engine, true, None, vec![]);
    let mut order = args(false);
    order["model"] = json!(TEXT_VIDEO);
    let (error, detail) = other.head("media", order.clone()).await;
    assert_eq!(error.as_deref(), Some("invalid_params"));
    assert_eq!(detail["field"], "start_image");
    order.as_object_mut().unwrap().remove("start_image");
    let (error, detail) = other.head("media", order).await;
    assert_eq!(error.as_deref(), Some("invalid_params"));
    assert_eq!(detail["field"], "aspect_ratio");
    assert!(other.fake.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn media_picture_video_refuses_invalid_or_unreadable_files_before_spending() {
    for (bytes, cap, id, reason) in [
        (STANDARD.decode(SMALL).unwrap(), None, OWN, "invalid_params"),
        (STANDARD.decode(WIDE).unwrap(), None, OWN, "invalid_params"),
        (
            STANDARD.decode(SQUARE).unwrap(),
            Some(90),
            OWN,
            "input_too_large",
        ),
        (b"not an image".to_vec(), None, OWN, "invalid_params"),
        (
            STANDARD.decode(SQUARE).unwrap(),
            None,
            FOREIGN,
            "input_unavailable",
        ),
    ] {
        let f = fixture(vec![], cap).await;
        f.fake.audio.set(id, "image/png", bytes);
        let mut order = args(false);
        order["start_image"] = json!(id);
        let (error, detail) = f.head("media", order).await;
        assert_eq!(error.as_deref(), Some(reason), "{detail}");
        assert_eq!(detail["field"], "start_image");
        assert_eq!(detail["start_image"]["min_width"], 300);
        assert_eq!(f.rows(), 0);
        assert!(f.fake.requests.lock().unwrap().is_empty());
        assert!(f.fake.opened.lock().unwrap().is_empty());
        assert!(!f.events().iter().any(|e| e == "route.account_for"));
    }
}

async fn lane(f: &mut Fixture, server: &MockServer) -> (Arc<Jobs>, Arc<Usage>) {
    let store = f.fake.store.clone();
    crate::service::migrate(&mut store.lock().unwrap()).unwrap();
    let usage = Arc::new(Usage::new(store.clone(), "fixture-usage-reader".into()));
    let objects = Arc::new(Objects::new(store.clone(), f.clock.clone()));
    let vault = Arc::new(RecordingVault::new());
    vault.script_list(vec![VaultListReply::Entries(vec![ListedKey {
        credential_id: "fixture-credential".into(),
        provider_ids: vec!["fal".into()],
        fusiform_provider_id: None,
        usable: true,
        hosts: Some(vec!["queue.fal.run".into()]),
    }])]);
    vault.script(
        "fixture-credential",
        vec![VaultReply::Described(ScopedCredential {
            // The real adapter puts the value in an HTTP header, unlike a stub adapter.
            credential: cortexkit_claustrum_client::ResolvedCredential::new(
                uuid::Uuid::new_v4().simple().to_string().into_bytes(),
                "1".into(),
                None,
            ),
            descriptor: KeyDescriptor {
                auth: Some(AuthDescriptor {
                    header: "Authorization".into(),
                    scheme: AuthScheme::Key,
                }),
                hosts: Some(vec!["queue.fal.run".into()]),
                invalid_key: None,
            },
        })],
    );
    let vault = Arc::new(ScopedVault::new(vault));
    let inventory = VaultInventory::default();
    inventory.refresh(vault.as_ref()).await;

    let row = kling_catalog::row();
    let catalog = Arc::new(
        CatalogService::new(
            store.clone(),
            Arc::new(RecordingCatalog::default()),
            f.fake.trust.clone(),
        )
        .with_rows(std::slice::from_ref(&row)),
    );
    let runner = Arc::new(AttemptRunner::new(
        RunnerServices {
            clock: f.clock.clone(),
            objects: objects.clone(),
            routing: Arc::new(StubRouting),
            usage: usage.clone(),
            vault,
            inventory,
        },
        [(
            row.key(),
            Arc::new(Fal::mock_for_row(&row, &server.uri()))
                as Arc<dyn colliculus_engines::engine::Engine>,
        )]
        .into(),
        vec![row],
        catalog,
        Config::default(),
    ));
    let jobs = Arc::new(Jobs::with_shared_engines(
        store,
        f.clock.clone(),
        f.bindings.clone(),
        LaneOptions::default(),
        objects.clone(),
        Arc::new(StubRouting),
        Some(runner),
    ));
    let lane = media_tools::runner::RunLane::new(jobs.clone(), jobs.clone(), objects);
    f.handler = f.handler_with_lane(Config::default(), Some(lane));
    (jobs, usage)
}

async fn recover(f: &Fixture, jobs: &Jobs, usage: &Usage) {
    jobs.startup().await.unwrap();
    usage.startup().await.unwrap();
    f.handler
        .0
        .media_tools
        .get()
        .unwrap()
        .recover()
        .await
        .unwrap();
    usage.recovery_finished().await.unwrap();
}

async fn let_fal_finish(server: &MockServer, ready: Arc<AtomicBool>, polled: Arc<Notify>) {
    Mock::given(method("POST")).and(path(format!("/{KLING}"))).respond_with(
        ResponseTemplate::new(200).set_body_json(json!({
            "request_id":"fixture-kling-order", "status_url":"https://queue.fal.run/order/status",
            "response_url":"https://queue.fal.run/order/result", "cancel_url":"https://queue.fal.run/order/cancel",
        }))
    ).mount(server).await;
    Mock::given(method("GET"))
        .and(path("/order/status"))
        .respond_with(move |_: &Request| {
            polled.notify_one();
            if ready.load(Ordering::SeqCst) {
                ResponseTemplate::new(200).set_body_json(json!({"status":"COMPLETED"}))
            } else {
                ResponseTemplate::new(202).set_body_json(json!({"status":"IN_PROGRESS"}))
            }
        })
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/order/result"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"video":{"url":"https://fal.media/out.mp4"}})),
        )
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/out.mp4"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "video/mp4")
                .set_body_bytes(MP4),
        )
        .mount(server)
        .await;
}

#[tokio::test]
async fn media_picture_video_orders_approved_bytes_and_resumes_the_same_fal_job() {
    for (audio, dollars, restart) in [(false, 560_000_000, false), (true, 840_000_000, true)] {
        let server = MockServer::start().await;
        let ready = Arc::new(AtomicBool::new(!restart));
        let polled = Arc::new(Notify::new());
        let_fal_finish(&server, ready.clone(), polled.clone()).await;
        let mut f = fixture(
            vec![
                filed(ask("budget-kling"), "el_kling"),
                Verdict::allow_with_hold("fixture-hold", HOLD_ENDS_MS).into(),
            ],
            None,
        )
        .await;
        let picture = square(restart);
        f.fake.audio.set(OWN, "image/png", picture.clone());
        let (error, reply) = f.head("media", args(audio)).await;
        assert_eq!(error, None, "{reply}");
        assert_eq!(reply["status"], "waiting_approval");
        assert_eq!(reply["card_id"], "el_kling");
        let id = reply["task_id"].as_str().unwrap();
        assert!(server.received_requests().await.unwrap().is_empty());
        {
            let requests = f.fake.requests.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].est_cost_nanos, dollars);
            assert_eq!(
                requests[0].media.as_ref().unwrap().output,
                "1 video, 5 s, from a picture"
            );
        }

        // Approve without a job lane, then rebuild the handler from the saved order.
        f.tick(30_000).await;
        assert_eq!(
            record(&f.fake.store, id).unwrap()["hold_id"],
            "fixture-hold"
        );
        let (mut jobs, mut usage) = lane(&mut f, &server).await;
        recover(&f, &jobs, &usage).await;
        f.tick(30_100).await;
        if restart {
            // The first status call proves the queue reference has been saved.
            tokio::time::timeout(Duration::from_secs(3), polled.notified())
                .await
                .unwrap();
            jobs.shutdown().await.unwrap();
            usage.shutdown().await.unwrap();
            // Once fal has accepted the order it needs neither the old nor the new picture.
            f.fake
                .audio
                .set(OWN, "image/png", STANDARD.decode(CHANGE).unwrap());
            ready.store(true, Ordering::SeqCst);
            (jobs, usage) = lane(&mut f, &server).await;
            recover(&f, &jobs, &usage).await;
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            // settle can return once a provider has accepted work, before its result lands.
            jobs.settle().await.unwrap();
            jobs.tool_job_ended().await;
        })
        .await
        .expect("the fal job never ended");
        f.tick(30_200).await;
        let (_, result) = f
            .head("media", json!({"action":"status", "task_id":id}))
            .await;
        assert_eq!(
            result["status"],
            "succeeded",
            "audio={audio}: {result}; events={:?}",
            f.events()
        );
        assert_eq!(result["artifact_ids"], json!(["art_0000000000000001"]));
        assert_eq!(f.fake.artifacts.load(Ordering::SeqCst), 1);
        f.tick(31_000).await;
        assert_eq!(f.fake.finished.lock().unwrap().len(), 1);
        assert_eq!(
            f.events()
                .iter()
                .filter(|event| *event == "artifact.stat")
                .count(),
            2
        );

        let requests = server.received_requests().await.unwrap();
        let starts: Vec<_> = requests
            .iter()
            .filter(|request| request.method.as_str() == "POST")
            .collect();
        let [start] = starts.as_slice() else {
            panic!("expected one queue submission")
        };
        let body: Value = serde_json::from_slice(&start.body).unwrap();
        let data = body["start_image_url"]
            .as_str()
            .unwrap()
            .strip_prefix("data:image/png;base64,")
            .unwrap();
        assert_eq!(STANDARD.decode(data).unwrap(), picture);
        assert_eq!(body["duration"], "5");
        assert_eq!(body["generate_audio"], audio);
        assert_eq!(body["prompt"], "The fern sways");
        assert!(body.get("aspect_ratio").is_none());
        for request in requests
            .iter()
            .filter(|request| request.url.path() != "/out.mp4")
        {
            assert_eq!(
                request.headers["x-fal-object-lifecycle-preference"],
                r#"{"expiration_duration_seconds": 604800}"#
            );
            assert!(!request.headers.contains_key("x-fal-store-io"));
        }
    }
}

#[tokio::test]
async fn media_picture_video_does_not_send_a_picture_changed_after_approval() {
    let server = MockServer::start().await;
    let mut f = fixture(
        vec![Verdict::allow_with_hold("fixture-hold", HOLD_ENDS_MS).into()],
        None,
    )
    .await;
    let (jobs, _) = lane(&mut f, &server).await;
    f.fake
        .audio
        .set(OWN, "image/png", STANDARD.decode(SQUARE).unwrap());
    let (err, reply) = f.head("media", args(false)).await;
    assert_eq!(err, None, "{reply}");
    assert_eq!(reply["status"], "accepted");
    f.fake
        .audio
        .set(OWN, "image/png", STANDARD.decode(CHANGE).unwrap());
    f.tick(0).await;
    jobs.settle().await.unwrap();
    f.tick(100).await;
    let id = reply["task_id"].as_str().unwrap();
    let result = sample_status(&f, id, "failed").await;
    assert_eq!(result["code"], "input_unavailable", "{result}");
    assert!(server.received_requests().await.unwrap().is_empty());
}
