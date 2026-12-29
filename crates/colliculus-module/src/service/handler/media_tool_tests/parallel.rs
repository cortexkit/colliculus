use std::{collections::HashSet, future::Future, pin::Pin};

use futures_util::{poll, FutureExt};

use super::*;

const CHUNK: usize = 2 * 1024 * 1024;

#[derive(Default)]
pub(super) struct PeerState {
    blocked_appends: Mutex<HashMap<String, Arc<Barrier>>>,
    blocked_sync_route: Mutex<Option<Arc<Barrier>>>,
    appends: Mutex<Vec<(String, u64)>>,
    wakes: Mutex<Option<Wakes>>,
}

#[derive(Default)]
struct Barrier {
    entered: Notify,
    resume: Notify,
}

#[derive(Default)]
struct Wakes {
    require_sync: bool,
    open: HashSet<String>,
    lost: HashSet<String>,
    sync_lists: Vec<Vec<String>>,
}

impl PeerState {
    fn block_sync_route(&self) -> Arc<Barrier> {
        let barrier = Arc::new(Barrier::default());
        *self.blocked_sync_route.lock().unwrap() = Some(barrier.clone());
        barrier
    }

    pub(super) async fn open_sync(&self) -> Result<(), PeerError> {
        let barrier = self.blocked_sync_route.lock().unwrap().take();
        let barrier = barrier.ok_or(PeerError::Unavailable)?;
        barrier.entered.notify_one();
        barrier.resume.notified().await;
        Ok(())
    }

    fn block_append(&self, number: usize) -> Arc<Barrier> {
        let barrier = Arc::new(Barrier::default());
        let id = format!("art_{number:016x}");
        assert!(self
            .blocked_appends
            .lock()
            .unwrap()
            .insert(id, barrier.clone())
            .is_none());
        barrier
    }

    pub(super) async fn append(&self, params: &Value) {
        let id = params["artifact_id"].as_str().unwrap();
        self.appends
            .lock()
            .unwrap()
            .push((id.to_owned(), params["offset"].as_u64().unwrap()));
        let barrier = self.blocked_appends.lock().unwrap().remove(id);
        if let Some(barrier) = barrier {
            barrier.entered.notify_one();
            barrier.resume.notified().await;
        }
    }

    pub(super) fn open(&self, id: &str) {
        if let Some(wakes) = self.wakes.lock().unwrap().as_mut() {
            wakes.open.insert(id.into());
        }
    }

    pub(super) fn finish(&self, id: &str) -> Result<(), PeerError> {
        if let Some(wakes) = self.wakes.lock().unwrap().as_mut() {
            if wakes.require_sync {
                return Err(PeerError::Refused(json!({"code":"sync_required"})));
            }
            if !wakes.open.remove(id) {
                return Err(PeerError::Refused(json!({"code":"unknown_key"})));
            }
        }
        Ok(())
    }

    pub(super) fn sync(&self, params: &Value) -> Value {
        let mut wakes = self.wakes.lock().unwrap();
        let Some(wakes) = wakes.as_mut() else {
            return json!({"lost":[], "unknown":[]});
        };
        let names: Vec<String> = serde_json::from_value(params["open"].clone()).unwrap();
        let lost: Vec<_> = wakes
            .open
            .iter()
            .filter(|id| !names.contains(id))
            .cloned()
            .collect();
        let unknown: Vec<_> = names
            .iter()
            .filter(|id| !wakes.open.contains(*id))
            .cloned()
            .collect();
        for id in &lost {
            wakes.open.remove(id);
            wakes.lost.insert(id.clone());
        }
        wakes.sync_lists.push(names);
        wakes.require_sync = false;
        json!({"lost":lost, "unknown":unknown})
    }
}

async fn order(f: &Fixture, count: u64, status: &str) -> String {
    let mut args = image_args();
    args["count"] = json!(count);
    let (error, reply) = f.head("media", args).await;
    assert_eq!(error, None, "{reply}");
    assert_eq!(reply["status"], status, "{reply}");
    reply["task_id"].as_str().unwrap().into()
}

async fn finish_large(f: &Fixture, jobs: &Jobs, order: &str) {
    let id: String = f
        .fake
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row(
            "SELECT id FROM jobs WHERE budget_request_id = ?1 AND status = 'queued'",
            [order],
            |row| row.get(0),
        )
        .unwrap();
    let bytes = vec![42; CHUNK + 1];
    let image = MediaValue::new(
        "image/png".into(),
        bytes.len() as u64,
        format!("{:x}", Sha256::digest(&bytes)),
    )
    .with_data(STANDARD.encode(bytes))
    .with_width(512)
    .with_height(512);
    let objects = Objects::new(f.fake.store.clone(), f.clock.clone());
    let output = objects
        .prepare_output(
            colliculus_core::jobs::TOOL_PRINCIPAL,
            &id,
            JobOutput::Image(ImageOutput::new(vec![image])),
        )
        .await
        .unwrap();
    jobs.finish(&id, Ok(output)).await.unwrap();
}

fn assert_woke_once(f: &Fixture, id: &str) {
    let finish = f.fake.finished.lock().unwrap();
    let found: Vec<_> = finish.iter().filter(|params| params["key"] == id).collect();
    assert_eq!(found.len(), 1, "{id}: {finish:?}");
    assert_eq!(found[0]["outcome"], "done");
}

fn assert_idle_gates(f: &Fixture) {
    assert!(f.handler.0.media_tools.get().unwrap().task_gates_idle());
}

fn driver_uses_fixture_clock(f: &mut Fixture) {
    Arc::get_mut(&mut f.handler.0).unwrap().services.clock = f.clock.clone();
}

async fn drive_until(
    mut drive: Pin<&mut impl Future<Output = Result<(), Refusal>>>,
    ready: impl Fn() -> bool,
) {
    // Admission dispatches routing on another Tokio task. Give that task a turn
    // without advancing time or letting the deliberately held peer time out.
    for _ in 0..64 {
        assert!(poll!(drive.as_mut()).is_pending());
        if ready() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("the runnable orders stopped advancing");
}

async fn cancel(f: &Fixture, id: &str) {
    let (error, reply) = f
        .head("media", json!({"action":"cancel","task_id":id}))
        .await;
    assert_eq!(error, None, "{reply}");
    assert_eq!(reply["status"], "cancelled");
}

fn job_count(f: &Fixture, id: &str) -> i64 {
    f.fake
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row(
            "SELECT count(*) FROM jobs WHERE budget_request_id = ?1",
            [id],
            |row| row.get(0),
        )
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn media_orders_advance_independently_during_a_chunked_handoff() {
    let mut f = Fixture::new(
        false,
        true,
        true,
        vec![
            Verdict::allow_with_hold("hold-a", HOLD_ENDS_MS).into(),
            Verdict::allow_with_hold("hold-b", HOLD_ENDS_MS).into(),
            filed(ask("card-c"), "el_parallel"),
            Verdict::allow_with_hold("hold-d", HOLD_ENDS_MS).into(),
            Reply::Blocked(Verdict::allow_with_hold("hold-c", HOLD_ENDS_MS)),
            Verdict::allow_with_hold("hold-e", HOLD_ENDS_MS).into(),
        ],
    );
    let jobs = f.attach_lane();
    driver_uses_fixture_clock(&mut f);
    let a = order(&f, 2, "accepted").await;
    let b = order(&f, 1, "accepted").await;
    let c = order(&f, 1, "waiting_approval").await;
    let d = order(&f, 1, "accepted").await;
    f.tick(0).await;
    finish_large(&f, &jobs, &a).await;

    let append = f.fake.parallel.block_append(1);
    let mut drive = std::pin::pin!(f.handler.drive_media_tasks());
    assert!(poll!(&mut drive).is_pending());
    assert_eq!(append.entered.notified().now_or_never(), Some(()));

    let mut cancel_a = std::pin::pin!(cancel(&f, &a));
    assert!(poll!(&mut cancel_a).is_pending());
    assert_eq!(job_count(&f, &a), 1);
    cancel(&f, &d).await;
    finish_sample_image(&f, &jobs, &b).await;
    f.clock.0.store(5_000, Ordering::SeqCst);
    f.handler.0.media_changed.notify_one();
    assert!(poll!(&mut drive).is_pending());
    assert_woke_once(&f, &b);
    assert_eq!(f.fake.entered.notified().now_or_never(), Some(()));
    assert_eq!(job_count(&f, &c), 0);

    let e = order(&f, 1, "accepted").await;
    f.fake.resume.notify_one();
    drive_until(drive.as_mut(), || {
        job_count(&f, &c) == 1 && job_count(&f, &e) == 1
    })
    .await;
    finish_sample_image(&f, &jobs, &c).await;
    finish_sample_image(&f, &jobs, &e).await;
    assert!(poll!(&mut drive).is_pending());
    assert_woke_once(&f, &c);
    assert_woke_once(&f, &e);
    assert_eq!(
        f.fake.parallel.appends.lock().unwrap().as_slice(),
        [("art_0000000000000001".into(), 0)]
    );
    assert!(poll!(&mut cancel_a).is_pending());

    append.resume.notify_one();
    tokio::select! {
        result = &mut drive => panic!("the driver ended: {result:?}"),
        () = &mut cancel_a => {}
    }
    sample_status(&f, &a, "cancelled").await;
    sample_status(&f, &d, "cancelled").await;
    assert_eq!(job_count(&f, &c), 1);
    assert_eq!(
        f.events()
            .iter()
            .filter(|e| *e == "awaited_work.cancel")
            .count(),
        2,
        "the two cancellations each reach prefrontal once"
    );
    assert_eq!(
        f.fake.parallel.appends.lock().unwrap().as_slice(),
        [
            ("art_0000000000000001".into(), 0),
            ("art_0000000000000001".into(), CHUNK as u64),
        ]
    );
    for hold in ["hold-a", "hold-b", "hold-c", "hold-d", "hold-e"] {
        assert_eq!(
            f.events()
                .iter()
                .filter(|e| **e == format!("release:{hold}"))
                .count(),
            1
        );
    }
    assert_idle_gates(&f);
}

#[tokio::test(start_paused = true)]
async fn media_timer_starts_the_fifth_after_a_slot_frees_and_recovers_the_four_in_flight() {
    let mut f = Fixture::new(
        false,
        true,
        true,
        (1..=5)
            .map(|n| Verdict::allow_with_hold(format!("hold-{n}"), HOLD_ENDS_MS).into())
            .collect(),
    );
    let jobs = f.attach_lane();
    driver_uses_fixture_clock(&mut f);
    let mut orders = Vec::new();
    for _ in 0..5 {
        orders.push(order(&f, 1, "accepted").await);
    }
    f.tick(0).await;
    for id in &orders {
        finish_large(&f, &jobs, id).await;
    }

    // Startup can't open the sync route. Its retry must leave room for every handoff.
    let _jobs = f.attach_lane();
    driver_uses_fixture_clock(&mut f);
    f.handler
        .0
        .media_tools
        .get()
        .unwrap()
        .recover()
        .await
        .unwrap();
    f.clock.0.store(30_000, Ordering::SeqCst);
    let sync = f.fake.parallel.block_sync_route();

    let appends: Vec<_> = (1..=5).map(|n| f.fake.parallel.block_append(n)).collect();
    {
        let mut drive = std::pin::pin!(f.handler.drive_media_tasks());
        assert!(poll!(&mut drive).is_pending());
        assert_eq!(sync.entered.notified().now_or_never(), Some(()));
        for append in &appends[..4] {
            assert_eq!(append.entered.notified().now_or_never(), Some(()));
        }
        assert_eq!(f.fake.artifacts.load(Ordering::SeqCst), 4);
        assert!(f.fake.finished.lock().unwrap().is_empty());

        appends[0].resume.notify_one();
        assert!(poll!(&mut drive).is_pending());
        assert_eq!(appends[4].entered.notified().now_or_never(), Some(()));
        assert_eq!(f.fake.finished.lock().unwrap().len(), 1);
    }
    assert_idle_gates(&f);

    let _restarted_jobs = f.attach_lane();
    f.handler
        .0
        .media_tools
        .get()
        .unwrap()
        .recover()
        .await
        .unwrap();
    f.tick(30_000).await;
    for id in &orders {
        sample_status(&f, id, "succeeded").await;
        assert_woke_once(&f, id);
        assert_eq!(job_count(&f, id), 1);
    }
    let events = f.events();
    assert_eq!(events.iter().filter(|e| *e == "artifact.seal").count(), 5);
    assert_eq!(
        events.iter().filter(|e| *e == "route.account_for").count(),
        5
    );
    for n in 1..=5 {
        let release = format!("release:hold-{n}");
        assert_eq!(events.iter().filter(|e| **e == release).count(), 1);
    }
    assert_idle_gates(&f);
}

#[tokio::test(start_paused = true)]
async fn media_timer_holds_off_only_an_unreadable_order() {
    let mut f = Fixture::new(
        false,
        true,
        true,
        vec![Verdict::allow().into(), Verdict::allow().into()],
    );
    let jobs = f.attach_lane();
    let broken = order(&f, 1, "accepted").await;
    let good = order(&f, 1, "accepted").await;
    f.fake
        .store
        .lock()
        .unwrap()
        .connection()
        .execute(
            "UPDATE media_tasks SET record=json_set(record, '$.status', 'unreadable') WHERE id=?1",
            [&broken],
        )
        .unwrap();
    f.tick(0).await;
    assert_eq!(job_count(&f, &broken), 0);
    finish_sample_image(&f, &jobs, &good).await;
    f.tick(0).await;
    assert_woke_once(&f, &good);
    assert_eq!(
        record(&f.fake.store, &broken).unwrap()["status"],
        "unreadable"
    );
    assert_idle_gates(&f);
}

#[tokio::test(start_paused = true)]
async fn media_sync_keeps_an_open_order_whose_reply_has_not_landed() {
    let mut f = Fixture::new(
        false,
        true,
        true,
        vec![Verdict::allow().into(), Verdict::allow().into()],
    );
    let jobs = f.attach_lane();
    *f.fake.parallel.wakes.lock().unwrap() = Some(Wakes::default());
    let old = order(&f, 1, "accepted").await;
    f.tick(0).await;
    finish_sample_image(&f, &jobs, &old).await;

    f.fake.block_open.store(true, Ordering::SeqCst);
    let mut pending = std::pin::pin!(order(&f, 1, "accepted"));
    assert!(poll!(&mut pending).is_pending());
    assert_eq!(f.fake.entered.notified().now_or_never(), Some(()));
    let new = {
        let mut wakes = f.fake.parallel.wakes.lock().unwrap();
        let wakes = wakes.as_mut().unwrap();
        wakes.require_sync = true;
        wakes.open.iter().find(|id| **id != old).unwrap().clone()
    };
    assert_eq!(record(&f.fake.store, &new).unwrap()["status"], "checking");

    f.tick(0).await; // The older order's finish gets sync_required.
    assert!(f.fake.finished.lock().unwrap().is_empty());
    f.tick(30_000).await; // Its retry syncs before finishing.
    {
        let wakes = f.fake.parallel.wakes.lock().unwrap();
        let wakes = wakes.as_ref().unwrap();
        assert_eq!(wakes.sync_lists.len(), 2);
        assert!(wakes.sync_lists[1].contains(&new));
        assert!(wakes.lost.is_empty(), "{:?}", wakes.lost);
    }
    assert_woke_once(&f, &old);

    f.fake.resume.notify_one();
    assert_eq!(pending.await, new);
    f.tick(30_000).await;
    finish_sample_image(&f, &jobs, &new).await;
    f.tick(30_000).await;
    assert_woke_once(&f, &new);
    assert_idle_gates(&f);
}
