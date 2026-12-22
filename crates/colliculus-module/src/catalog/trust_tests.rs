use super::{
    fake::{trust, RecordingCatalog, ScriptedTrust, FIRST_TRUST_ID},
    *,
};
use colliculus_engines::rows::compiled_rows;
use fusiform_protocol::{catalog_trust::CatalogTrustState as State, CatalogTrust};
use std::{io::ErrorKind, path::Path};

macro_rules! sample {
    ($name:literal) => {
        include_str!(concat!(
            "../../test-vectors/fusiform-catalog-trust-v1/",
            $name,
            ".json"
        ))
    };
}

const SECOND: &str = "abcdefabcdefabcdefabcdefabcdefab";

/// Answers `catalog.status`, or refuses when there is nothing to answer.
struct Status(Mutex<Option<String>>);

#[async_trait]
impl PeerTransport for Status {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        assert_eq!((method, params), ("catalog.status", json!({})));
        let reply = self.0.lock().unwrap().clone();
        reply.map(Into::into).ok_or(PeerError::Unavailable)
    }
}

/// A service that reads a trust file through the production reader.
struct Files {
    data: tempfile::TempDir,
    status: Arc<Status>,
    catalog: CatalogService,
}

impl Files {
    fn new() -> Self {
        let data = tempfile::tempdir().unwrap();
        std::fs::create_dir(data.path().join("fusiform")).unwrap();
        let status = Arc::new(Status(Mutex::default()));
        let catalog = CatalogService::new(
            store(&data.path().join("media.sqlite")),
            Arc::new(RecordingCatalog::default()),
            Arc::new(TrustReader::new(data.path(), status.clone())),
        );
        Self {
            data,
            status,
            catalog,
        }
    }

    fn write(&self, body: &str) {
        std::fs::write(self.path(), body).unwrap();
    }

    fn path(&self) -> std::path::PathBuf {
        self.data.path().join("fusiform/catalog-trust.json")
    }

    async fn permits(&self, id: Option<&str>) -> Result<(), CatalogError> {
        self.catalog.permit_send(id).await
    }
}

/// The module runs on several threads, where a blocking read takes another path
/// than on the single thread of the other tests.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_file_is_read_from_a_runtime_with_several_threads() {
    let f = Files::new();
    f.write(&serde_json::to_string(&verified(FIRST_TRUST_ID)).unwrap());
    let reads = tokio::spawn(async move {
        let permitted = f.permits(Some(FIRST_TRUST_ID)).await;
        (permitted, f.permits(Some("other")).await)
    });
    assert_eq!(reads.await.unwrap(), (Ok(()), Err(CatalogError::Outdated)));
}

fn store(path: &Path) -> Arc<Mutex<Store>> {
    let mut store = Store::open(path).unwrap();
    crate::service::migrate(&mut store).unwrap();
    Arc::new(Mutex::new(store))
}

fn row() -> EngineRow {
    compiled_rows().unwrap().remove(0)
}

fn answer(id: Option<&str>, at: i64, api: &str) -> CatalogAnswer {
    CatalogAnswer {
        trust_id: id.map(str::to_owned),
        resolved_at_ms: Some(at),
        value: CatalogValue::Entry(CatalogEntry {
            decommissioned: false,
            wire_api: Some(api.into()),
            price_states: Default::default(),
            pricing: Default::default(),
        }),
    }
}

fn verified(id: &str) -> CatalogTrust {
    trust(State::Verified, id, 1)
}

struct Scripted {
    directory: tempfile::TempDir,
    trust: Arc<ScriptedTrust>,
    source: Arc<RecordingCatalog>,
    catalog: CatalogService,
}

impl Scripted {
    fn new(trust: Arc<ScriptedTrust>) -> Self {
        Self::reopen(tempfile::tempdir().unwrap(), trust)
    }

    fn reopen(directory: tempfile::TempDir, trust: Arc<ScriptedTrust>) -> Self {
        let source = Arc::new(RecordingCatalog::default());
        let catalog = CatalogService::new(
            store(&directory.path().join("media.sqlite")),
            source.clone(),
            trust.clone(),
        )
        .with_rows(&[row()]);
        Self {
            directory,
            trust,
            source,
            catalog,
        }
    }

    /// Starts again on the same store.
    fn restart(self, trust: Arc<ScriptedTrust>) -> Self {
        drop(self.catalog);
        Self::reopen(self.directory, trust)
    }

    fn save(&self, answer: &CatalogAnswer) {
        let engine = row().engine;
        let store = self.catalog.store.lock().unwrap();
        assert!(catalog::apply(&store, &engine.provider, &engine.model, answer).unwrap());
    }

    /// What the store holds, whether or not it may be used.
    fn saved(&self) -> Option<CatalogRecord> {
        let engine = row().engine;
        let store = self.catalog.store.lock().unwrap();
        catalog::record(&store, &engine.provider, &engine.model).unwrap()
    }

    fn record(&self) -> Result<Option<CatalogRecord>, CatalogError> {
        let engine = row().engine;
        self.catalog.record(&engine.provider, &engine.model)
    }

    async fn checked(&self) -> Result<(), CatalogError> {
        self.catalog.permit_send(None).await
    }
}

fn file_id(body: &str) -> String {
    let body: Value = serde_json::from_str(body).unwrap();
    body["id"].as_str().unwrap().into()
}

#[tokio::test]
async fn every_trust_sample_decodes_through_the_reader_and_says_what_its_readme_row_says() {
    let old = file_id(sample!("verified-file"));
    let after = file_id(sample!("restored-file-after"));
    // Each file and the status that goes with it, the id a saved copy has, and
    // what that copy may be used for.
    for (file, statuses, held, expected) in [
        (
            sample!("verified-file"),
            vec![sample!("verified-status")],
            Some(old.clone()),
            Ok(()),
        ),
        (
            sample!("withdrawn-file"),
            vec![sample!("withdrawn-status")],
            Some(file_id(sample!("withdrawn-file"))),
            Err(CatalogError::Withdrawn),
        ),
        (
            sample!("first-release-pending-file"),
            vec![sample!("first-release-pending-status")],
            Some(file_id(sample!("first-release-pending-file"))),
            Err(CatalogError::Outdated),
        ),
        (
            sample!("recovered-file"),
            vec![sample!("recovered-status")],
            Some(old.clone()),
            Err(CatalogError::Outdated),
        ),
        (
            sample!("restored-file-before"),
            vec![],
            Some(old.clone()),
            Ok(()),
        ),
        (
            sample!("restored-file-after"),
            vec![sample!("restored-status"), sample!("proof-pending-status")],
            Some(after),
            Ok(()),
        ),
        (
            sample!("upgraded-file"),
            vec![sample!("upgraded-status")],
            None,
            Ok(()),
        ),
    ] {
        let from_file = Files::new();
        from_file.write(file);
        let check = from_file.catalog.refresh_trust().await;
        let expected_trust: CatalogTrust = serde_json::from_str(file).unwrap();
        assert_eq!(check, TrustCheck::Known(expected_trust), "{file}");
        assert_eq!(from_file.permits(held.as_deref()).await, expected, "{file}");
        for status in statuses {
            // Without a file, status says the same.
            let from_status = Files::new();
            *from_status.status.0.lock().unwrap() = Some(
                json!({"result":
                serde_json::from_str::<Value>(status).unwrap()})
                .to_string(),
            );
            assert_eq!(from_status.catalog.refresh_trust().await, check, "{file}");
            assert_eq!(
                from_status.permits(held.as_deref()).await,
                expected,
                "{file}"
            );
        }
        // Only the upgraded store lets a copy without an id be used.
        assert_eq!(
            from_file.permits(None).await.is_ok(),
            file == sample!("upgraded-file"),
            "{file}"
        );
    }
    let ids = ["verified-file", "withdrawn-file", "recovered-file"].len();
    let distinct: std::collections::BTreeSet<_> = [
        file_id(sample!("verified-file")),
        file_id(sample!("withdrawn-file")),
        file_id(sample!("recovered-file")),
    ]
    .into();
    assert_eq!(distinct.len(), ids);
}

struct Wire(Mutex<Option<Result<Vec<u8>, PeerError>>>);

#[async_trait]
impl PeerTransport for Wire {
    async fn call(&self, _: &str, _: Value) -> Result<Vec<u8>, PeerError> {
        self.0.lock().unwrap().take().unwrap()
    }
}

#[tokio::test]
async fn the_data_reply_and_the_refusal_samples_decode_through_the_client() {
    let read = |reply| async move {
        CatalogClient::new(Arc::new(Wire(Mutex::new(Some(reply)))))
            .get("fixture", "example", &[])
            .await
    };
    let answer = read(Ok(sample!("catalog-get").into())).await.unwrap();
    assert_eq!(answer.trust_id.unwrap(), file_id(sample!("verified-file")));
    let refusal: Value = serde_json::from_str(sample!("withdrawn-catalog-get")).unwrap();
    let detail: fusiform_protocol::CatalogWithdrawnDetail =
        serde_json::from_value(refusal["detail"].clone()).unwrap();
    assert_eq!(detail.trust.id, file_id(sample!("withdrawn-file")));
    assert_eq!(
        read(Err(PeerError::Refused(refusal))).await,
        Err(CatalogError::Withdrawn)
    );
}

#[tokio::test]
async fn an_unreadable_or_unknown_trust_file_is_an_outage_and_not_a_withdrawal() {
    let valid: Value = serde_json::from_str(sample!("upgraded-file")).unwrap();
    let mut bodies = vec!["{".to_owned()];
    for (field, value) in [
        ("format", "cortexkit-catalog-trust/v2"),
        ("state", "retired"),
        ("id", "short"),
    ] {
        let mut body = valid.clone();
        body[field] = json!(value);
        bodies.push(body.to_string());
    }
    for body in bodies {
        let f = Files::new();
        f.write(&body);
        // A status answer does not stand in for a file that is there.
        *f.status.0.lock().unwrap() = Some(sample!("upgraded-status").into());
        assert_eq!(f.permits(None).await, Err(CatalogError::TrustUnknown));
        assert_eq!(CatalogError::TrustUnknown.reason(), "catalog_unchecked");
        assert!(!f.catalog.withdrawn());
        f.write(sample!("upgraded-file"));
        assert_eq!(f.permits(None).await, Ok(()));
    }
}

#[tokio::test]
async fn a_status_reply_that_is_not_one_never_counts_as_an_older_catalog() {
    for reply in ["{}", "[]", "nonsense", r#"{"source":"x","trust":null}"#] {
        let f = Files::new();
        *f.status.0.lock().unwrap() = Some(reply.into());
        assert_eq!(
            f.permits(None).await,
            Err(CatalogError::TrustUnknown),
            "{reply}"
        );
    }
}

#[tokio::test]
async fn an_older_model_catalog_is_remembered_until_a_trust_file_appears() {
    let f = Scripted::new(ScriptedTrust::not_served());
    f.save(&answer(None, 10, "https://old.example"));
    f.checked().await.unwrap();
    assert!(f.record().unwrap().is_some());

    // That catalog is down when this module starts again.
    let down = ScriptedTrust::with_file(Err(ErrorKind::NotFound));
    let f = f.restart(down);
    assert!(f.record().unwrap().is_some());
    f.checked().await.unwrap();
    assert_eq!(f.trust.asked(), 0, "a send must not wait for it");
    assert_eq!(f.catalog.refresh_trust().await, TrustCheck::NotServed);

    // The upgraded one writes a file, and the copy is from before its trust.
    f.trust.set_file(Ok(verified(SECOND)));
    assert_eq!(f.checked().await, Err(CatalogError::Outdated));
    let f = f.restart(ScriptedTrust::with_file(Err(ErrorKind::NotFound)));
    assert_eq!(f.checked().await, Err(CatalogError::TrustUnknown));
}

#[tokio::test]
async fn an_older_catalog_replaced_without_a_file_is_noticed_through_status() {
    let f = Scripted::new(ScriptedTrust::not_served());
    f.checked().await.unwrap();
    let f = f.restart(ScriptedTrust::with_file(Err(ErrorKind::NotFound)));
    f.trust
        .set_status(Ok(Some(trust(State::Withdrawn, SECOND, 1))));
    assert!(f.catalog.refresh_trust().await.is_withdrawn());
    assert_eq!(f.checked().await, Err(CatalogError::Withdrawn));
}

#[tokio::test(start_paused = true)]
async fn no_file_and_no_answer_permits_nothing_and_is_asked_again() {
    let f = Scripted::new(ScriptedTrust::with_file(Err(ErrorKind::NotFound)));
    f.save(&answer(Some(FIRST_TRUST_ID), 10, "https://saved.example"));
    assert_eq!(f.record(), Err(CatalogError::TrustUnknown));
    assert_eq!(f.checked().await, Err(CatalogError::TrustUnknown));
    // Let the question that the first read started end before the answer changes.
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    f.trust.set_status(Ok(Some(verified(FIRST_TRUST_ID))));
    tokio::time::advance(Duration::from_millis(1_000)).await;
    // The reader that can't wait starts the question; the next one has it.
    assert_eq!(f.record(), Err(CatalogError::TrustUnknown));
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    assert!(f.record().unwrap().is_some());
}

#[tokio::test(start_paused = true)]
async fn a_look_at_the_trust_file_is_used_for_at_most_a_second_and_never_for_a_send() {
    let f = Scripted::new(ScriptedTrust::verified());
    f.save(&answer(None, 10, "https://saved.example"));
    assert!(f.record().is_ok());
    f.trust.withdraw();
    tokio::time::advance(Duration::from_millis(999)).await;
    assert!(f.record().is_ok());
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(f.record(), Err(CatalogError::Withdrawn));

    let f = Scripted::new(ScriptedTrust::verified());
    f.checked().await.unwrap();
    f.trust.withdraw();
    assert_eq!(f.checked().await, Err(CatalogError::Withdrawn));
}

#[tokio::test]
async fn a_withdrawal_holds_until_trust_is_verified_whatever_happens_to_the_file() {
    let held = || async {
        let f = Scripted::new(ScriptedTrust::verified());
        f.save(&answer(None, 10, "https://saved.example"));
        f.trust.withdraw();
        assert_eq!(f.checked().await, Err(CatalogError::Withdrawn));
        f
    };
    for restart in [false, true] {
        for (file, status) in [
            // The file is gone and an older Model Catalog answers, or none.
            (Err(ErrorKind::NotFound), Ok(None)),
            (Err(ErrorKind::NotFound), Err(CatalogError::Unavailable)),
            (Err(ErrorKind::PermissionDenied), Ok(None)),
            (
                Ok(trust(State::FirstReleasePending, SECOND, 9)),
                Err(CatalogError::Unavailable),
            ),
            (
                Err(ErrorKind::NotFound),
                Ok(Some(trust(State::FirstReleasePending, SECOND, 9))),
            ),
        ] {
            for release_by_file in [false, true] {
                let mut f = held().await;
                if restart {
                    f = f.restart(ScriptedTrust::with_file(Err(ErrorKind::NotFound)));
                    assert_eq!(f.record(), Err(CatalogError::Withdrawn));
                }
                f.trust.set_file(file.clone());
                f.trust.set_status(status.clone());
                assert_eq!(f.checked().await, Err(CatalogError::Withdrawn));
                assert!(f.catalog.refresh_trust().await.is_withdrawn());
                assert!(f.catalog.withdrawn());

                let again = Scripted::restart(f, {
                    let trust = ScriptedTrust::with_file(Err(ErrorKind::NotFound));
                    if release_by_file {
                        trust.set_file(Ok(verified(SECOND)));
                    } else {
                        trust.set_status(Ok(Some(verified(SECOND))));
                    }
                    trust
                });
                assert_eq!(
                    again.catalog.permit_send(Some(SECOND)).await,
                    Ok(()),
                    "restart {restart}, by file {release_by_file}"
                );
                assert_eq!(again.record(), Err(CatalogError::Outdated));
            }
        }
    }
}

#[tokio::test]
async fn a_refusal_that_is_the_only_sign_of_a_withdrawal_is_remembered() {
    for older_catalog in [false, true] {
        // The file is gone, and status still answers as before the withdrawal.
        let status = if older_catalog {
            None
        } else {
            Some(verified(FIRST_TRUST_ID))
        };
        let source = ScriptedTrust::with_file(Err(ErrorKind::NotFound));
        source.set_status(Ok(status));
        let f = Scripted::new(source);
        f.source.push(Err(CatalogError::Withdrawn));
        assert_eq!(
            f.catalog.refresh(&row()).await,
            Err(CatalogError::Withdrawn)
        );
        // An older Model Catalog after a restart does not release it.
        let f = f.restart(ScriptedTrust::not_served());
        assert_eq!(f.checked().await, Err(CatalogError::Withdrawn));
        assert_eq!(f.record(), Err(CatalogError::Withdrawn));
    }
    // A file that says verified is newer than the refusal, and decides.
    let f = Scripted::new(ScriptedTrust::with_file(Ok(verified(FIRST_TRUST_ID))));
    f.source.push(Err(CatalogError::Withdrawn));
    assert_eq!(
        f.catalog.refresh(&row()).await,
        Err(CatalogError::Withdrawn)
    );
    assert_eq!(f.catalog.permit_send(Some(FIRST_TRUST_ID)).await, Ok(()));
}

#[tokio::test]
async fn a_late_answer_from_an_ended_trust_period_is_dropped() {
    let f = Scripted::new(ScriptedTrust::with_file(Ok(verified(FIRST_TRUST_ID))));
    let release =
        f.source
            .push_blocked(Ok(answer(Some(FIRST_TRUST_ID), 99, "https://late.example")));
    let late = f.catalog.trigger(&row());
    f.source.wait_for_calls(1).await;
    f.trust.set_file(Ok(verified(SECOND)));
    f.save(&answer(Some(SECOND), 5, "https://new.example"));
    release.add_permits(1);
    assert_eq!(late.wait().await, Err(CatalogError::Outdated));
    let saved = f.saved().unwrap();
    assert_eq!(saved.trust_id.as_deref(), Some(SECOND));
    assert_eq!(saved.resolved_at_ms, 5);

    // The same while the catalog is withdrawn, and its refusal, change nothing.
    for reply in [
        Ok(answer(Some(SECOND), 200, "https://late.example")),
        Err(CatalogError::Withdrawn),
    ] {
        f.trust.set_file(Ok(verified(SECOND)));
        let release = f.source.push_blocked(reply);
        let calls = f.source.calls().len();
        let late = f.catalog.trigger(&row());
        f.source.wait_for_calls(calls + 1).await;
        f.trust.withdraw();
        release.add_permits(1);
        assert_eq!(late.wait().await, Err(CatalogError::Withdrawn));
        assert_eq!(f.saved().unwrap(), saved);
    }
}

#[tokio::test]
async fn an_unknown_model_is_remembered_only_for_the_period_it_was_asked_in() {
    let f = Scripted::new(ScriptedTrust::with_file(Ok(verified(FIRST_TRUST_ID))));
    let refusal = Err(CatalogError::NoCoverage(None));
    f.save(&answer(Some(FIRST_TRUST_ID), 40, "https://saved.example"));
    f.source.push(refusal.clone());
    f.catalog.refresh(&row()).await.unwrap();
    let tombstone = f.saved().unwrap();
    assert_eq!(tombstone.value, CatalogValue::Tombstone);
    assert_eq!(tombstone.trust_id.as_deref(), Some(FIRST_TRUST_ID));
    assert_eq!(tombstone.resolved_at_ms, 40);

    let release = f.source.push_blocked(refusal);
    let late = f.catalog.trigger(&row());
    f.source.wait_for_calls(2).await;
    f.trust.set_file(Ok(verified(SECOND)));
    f.save(&answer(Some(SECOND), 1, "https://new.example"));
    release.add_permits(1);
    assert_eq!(late.wait().await, Err(CatalogError::Outdated));
    assert_eq!(f.saved().unwrap().trust_id.as_deref(), Some(SECOND));
    assert_ne!(f.saved().unwrap().value, CatalogValue::Tombstone);
}

#[tokio::test]
async fn rows_saved_without_an_id_work_only_while_verified_since_the_upgrade() {
    for (file, expected) in [
        (trust(State::Verified, SECOND, 0), Ok(())),
        (
            trust(State::Verified, SECOND, 1),
            Err(CatalogError::Outdated),
        ),
        (
            trust(State::FirstReleasePending, SECOND, 0),
            Err(CatalogError::Outdated),
        ),
        (
            trust(State::Withdrawn, SECOND, 0),
            Err(CatalogError::Withdrawn),
        ),
    ] {
        let f = Scripted::new(ScriptedTrust::with_file(Ok(file)));
        // As the previous schema's rows look after the migration.
        f.save(&answer(None, 10, "https://saved.example"));
        assert_eq!(f.record().map(|record| assert!(record.is_some())), expected);
    }
}

#[tokio::test]
async fn a_copy_from_an_earlier_period_is_withheld_and_read_again() {
    let f = Scripted::new(ScriptedTrust::with_file(Ok(verified(SECOND))));
    f.save(&answer(Some(FIRST_TRUST_ID), 50, "https://old.example"));
    let engine = row().engine;
    f.source.set(
        &engine.provider,
        &engine.model,
        answer(Some(SECOND), 1, "https://new.example"),
    );
    let mut changed = f.catalog.subscribe();
    assert_eq!(f.record(), Err(CatalogError::Outdated));
    assert_eq!(
        EngineBases::base(&f.catalog, &engine.kind, &engine.provider, &engine.model),
        None
    );
    changed.changed().await.unwrap();
    let CatalogValue::Entry(entry) = f.record().unwrap().unwrap().value else {
        panic!("the fresh read must be saved")
    };
    assert_eq!(entry.wire_api.as_deref(), Some("https://new.example"));
    assert_eq!(f.source.calls().len(), 1, "one read runs at a time");
}

#[tokio::test]
async fn trust_changes_are_logged_once_each() {
    use crate::logging::tests::{in_fresh_process, Capture};
    use tracing_subscriber::layer::SubscriberExt;
    if !in_fresh_process(&format!(
        "{}::trust_changes_are_logged_once_each",
        module_path!().split_once("::").unwrap().1
    )) {
        return;
    }
    let log = Capture::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(log.clone()))
        .unwrap();
    let f = Scripted::new(ScriptedTrust::verified());
    f.save(&answer(None, 10, "https://saved.example"));
    f.checked().await.unwrap();
    f.trust.withdraw();
    for _ in 0..3 {
        assert!(f.checked().await.is_err());
        assert!(f.catalog.refresh_trust().await.is_withdrawn());
    }
    f.trust.set_file(Ok(verified(SECOND)));
    for _ in 0..3 {
        f.catalog.permit_send(Some(SECOND)).await.unwrap();
    }
    f.trust.set_file(Err(ErrorKind::PermissionDenied));
    for _ in 0..3 {
        assert!(f.checked().await.is_err());
    }
    f.trust.set_file(Ok(verified(SECOND)));
    f.catalog.permit_send(Some(SECOND)).await.unwrap();
    let lines = log.0.lock().unwrap().clone();
    // An id is the only value besides the fixed codes and words.
    assert_eq!(lines[1]["trust_id"], SECOND);
    assert_eq!(
        lines
            .iter()
            .map(|line| line["message"].as_str())
            .collect::<Vec<_>>(),
        [
            "model catalog withdrawn",
            "model catalog trust verified again",
            "model catalog trust can't be checked",
            "model catalog trust verified again",
        ]
    );
}
