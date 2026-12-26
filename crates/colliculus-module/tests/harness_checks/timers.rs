use super::*;
use colliculus_core::objects::ObjectService;
use colliculus_core::routing::RoutingService;
use colliculus_module::peers::{RoutingClient, RoutingPeer};
use cortexkit_role_routing::describe::RoleDescribe;
use std::collections::BTreeSet;

use crate::harness::PeerClock;

#[derive(Default)]
struct Timers {
    routing: Mutex<BTreeSet<u64>>,
    jobs: Mutex<BTreeSet<u64>>,
    objects: Mutex<BTreeSet<u64>>,
    events: Mutex<Vec<String>>,
}

struct TimerProbe {
    state: Arc<Timers>,
    clock: PeerClock,
    client: RoutingClient,
}

impl TimerProbe {
    fn settle_lane(&self, name: &str) {
        self.state
            .events
            .lock()
            .unwrap()
            .push(format!("settle {name} {}", self.clock.now_ms()));
    }
    fn fire(&self, name: &str, timers: &Mutex<BTreeSet<u64>>, now: u64) {
        let due = timers.lock().unwrap().pop_first().unwrap();
        assert_eq!(now, due);
        assert_eq!(self.clock.now_ms(), due);
        self.state
            .events
            .lock()
            .unwrap()
            .push(format!("fire {name} {due}"));
        if name == "routing" && due == 10 {
            self.state.routing.lock().unwrap().insert(15);
        }
        if name == "jobs" && due == 20 {
            self.state.routing.lock().unwrap().insert(25);
        }
        if name == "objects" && due == 12 {
            self.state.jobs.lock().unwrap().insert(13);
        }
    }
}
#[async_trait]
impl ObjectService for TimerProbe {
    async fn startup(&self) -> Result<(), Refusal> {
        Ok(())
    }
    async fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        Ok(self.state.objects.lock().unwrap().first().copied())
    }
    async fn fire_timer(&self, now: u64) -> Result<(), Refusal> {
        self.fire("objects", &self.state.objects, now);
        Ok(())
    }
}

#[async_trait]
impl JobService for TimerProbe {
    async fn startup(&self) -> Result<(), Refusal> {
        Ok(())
    }
    async fn settle(&self) -> Result<(), Refusal> {
        self.settle_lane("jobs");
        Ok(())
    }
    async fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        Ok(self.state.jobs.lock().unwrap().first().copied())
    }
    async fn fire_timer(&self, now: u64) -> Result<(), Refusal> {
        self.fire("jobs", &self.state.jobs, now);
        Ok(())
    }
    async fn shutdown(&self) -> Result<(), Refusal> {
        Ok(())
    }
}
#[async_trait]
impl RoutingService for TimerProbe {
    async fn startup(&self) -> Result<(), Refusal> {
        Ok(())
    }
    async fn settle(&self) -> Result<(), Refusal> {
        self.settle_lane("routing");
        Ok(())
    }
    async fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        Ok(self.state.routing.lock().unwrap().first().copied())
    }
    async fn fire_timer(&self, now: u64) -> Result<(), Refusal> {
        self.fire("routing", &self.state.routing, now);
        Ok(())
    }
    async fn shutdown(&self) -> Result<(), Refusal> {
        Ok(())
    }
}
#[async_trait]
impl RoutingPeer for TimerProbe {
    async fn role_describe(&self) -> Result<RoleDescribe, Refusal> {
        self.client.role_describe().await
    }
}

#[tokio::test]
async fn advances_in_due_order_including_new_timers_and_fixed_order_ties() {
    let state = Arc::new(Timers::default());
    state.routing.lock().unwrap().extend([10, 30]);
    state.jobs.lock().unwrap().extend([20, 30, 80]);
    state.objects.lock().unwrap().extend([12, 30, 95]);
    let subject = Harness::with_factory(Arc::new({
        let state = state.clone();
        move |fixtures| {
            let mut services = empty_services(fixtures);
            let probe = Arc::new(TimerProbe {
                state: state.clone(),
                clock: fixtures.clock.clone(),
                client: fixtures.routing.read().unwrap().client(),
            });
            services.jobs = probe.clone();
            services.objects = probe.clone();
            services.routing = probe;
            services
        }
    }))
    .await
    .unwrap();
    state.events.lock().unwrap().clear();
    subject.advance_clock(40).await.unwrap();
    let mut expected = vec!["settle routing 0".to_owned(), "settle jobs 0".to_owned()];
    for (lane, due) in [
        ("routing", 10),
        ("objects", 12),
        ("jobs", 13),
        ("routing", 15),
        ("jobs", 20),
        ("routing", 25),
        ("routing", 30),
        ("jobs", 30),
        ("objects", 30),
    ] {
        expected.extend([
            format!("fire {lane} {due}"),
            format!("settle routing {due}"),
            format!("settle jobs {due}"),
        ]);
    }
    assert_eq!(*state.events.lock().unwrap(), expected);
    assert_eq!(subject.fixtures.clock.now_ms(), 40);
    assert_eq!(*state.jobs.lock().unwrap(), BTreeSet::from([80]));
    assert_eq!(*state.objects.lock().unwrap(), BTreeSet::from([95]));
    state.events.lock().unwrap().clear();
    subject.advance_clock(40).await.unwrap();
    assert_eq!(
        *state.events.lock().unwrap(),
        [
            "settle routing 40",
            "settle jobs 40",
            "fire jobs 80",
            "settle routing 80",
            "settle jobs 80"
        ]
    );
    assert_eq!(subject.fixtures.clock.now_ms(), 80);
    subject.shutdown().await.unwrap();
}

#[tokio::test]
async fn shared_clock_drives_the_daily_usage_prune() {
    use colliculus_core::usage::{Usage, UsageService};
    use cortexkit_role_media::usage::UsageAckRequest;

    let subject = Harness::with_factory(Arc::new(|fixtures| {
        let mut services = empty_services(fixtures);
        services.usage = Arc::new(
            Usage::new(fixtures.store.clone(), "fixture-reader".into())
                .with_clock(Arc::new(fixtures.clock.clone())),
        );
        services
    }))
    .await
    .unwrap();
    let store = &subject.fixtures.store;
    let usage = Usage::new(store.clone(), "fixture-reader".into())
        .with_clock(Arc::new(subject.fixtures.clock.clone()));
    usage.seed_usage_entry(vec![0xff]).await.unwrap();
    usage
        .ack("fixture-reader", UsageAckRequest::new(1))
        .await
        .unwrap();

    let count = || {
        store
            .lock()
            .unwrap()
            .connection()
            .query_row("SELECT count(*) FROM usage_entries", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap()
    };
    const DAY_MS: u64 = 24 * 60 * 60 * 1000;
    subject.advance_clock(30 * DAY_MS).await.unwrap();
    assert_eq!(count(), 1);
    subject.advance_clock(DAY_MS - 1).await.unwrap();
    assert_eq!(count(), 1);
    subject.advance_clock(1).await.unwrap();
    assert_eq!(count(), 0);
    subject.shutdown().await.unwrap();
}

/// A store whose jobs were never deleted gets its first sweep after recovery,
/// which first writes the usage entry that the last run still owed.
#[tokio::test]
async fn a_restart_deletes_old_jobs_and_calls_after_recovery() {
    use cortexkit_role_media::{
        describe::{Engine, Kind, LatencyClass},
        jobs::{ImageInput, JobInput, SubmitRequest},
        usage::{ChargeBasis, UsageRecord, UsageStatus},
    };

    const DAY_MS: u64 = 24 * 60 * 60 * 1000;
    let subject = Harness::new().await.unwrap();
    subject.advance_clock(40 * DAY_MS).await.unwrap();
    let ended = 38 * DAY_MS;
    let store = subject.fixtures.store.clone();
    let execute = |sql: String| {
        store
            .lock()
            .unwrap()
            .connection()
            .execute_batch(&sql)
            .unwrap()
    };
    let count = |table: &str| {
        store
            .lock()
            .unwrap()
            .connection()
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap()
    };
    let engine = serde_json::to_string(&Engine::new(
        Kind::Image,
        "local".into(),
        "local".into(),
        true,
        vec!["image/png".into()],
        LatencyClass::Batch,
    ))
    .unwrap();
    let request = serde_json::to_string(&SubmitRequest::new(
        "old".into(),
        Kind::Image,
        JobInput::Image(ImageInput::new("old prompt".into())),
        "local".into(),
    ))
    .unwrap();
    let template = serde_json::to_string(
        &UsageRecord::new(
            "old/1".into(),
            "alice".into(),
            "local".into(),
            "local".into(),
            ChargeBasis::Local,
            UsageStatus::Cancelled,
        )
        .with_job_id("old".into())
        .with_times(1, 1),
    )
    .unwrap();
    execute(format!(
        "INSERT INTO jobs(id,principal,client_job_id,request,engine,accepted_at_ms,status,ended_at_ms,objects_linked,objects_ended)
             VALUES ('old','alice','old','{request}','{engine}',1,'cancelled',{ended},1,1);
         INSERT INTO usage_attempts(job_id,attempt,record_id,template) VALUES ('old',1,'old/1',CAST('{template}' AS BLOB));
         INSERT INTO realtime_ended_calls VALUES ('alice','call','{{}}',1);"
    ));
    subject.restart().await.unwrap();
    assert_eq!((count("jobs"), count("usage_entries")), (1, 1));

    subject.advance_clock(0).await.unwrap();
    assert_eq!(count("jobs"), 0);
    assert_eq!(count("usage_attempts"), 0);
    assert_eq!(count("realtime_ended_calls"), 0);
    subject.restart().await.unwrap();
    subject.advance_clock(0).await.unwrap();
    assert_eq!(count("usage_entries"), 1, "an entry is never written twice");
    subject.shutdown().await.unwrap();
}
