use super::{tool::pending, *};
use std::sync::mpsc;
use tokio::task::JoinHandle;

/// Runs a test whose only thread for blocking work can be kept busy, so that a
/// recording waits to be measured for as long as the test needs.
fn run(test: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap()
        .block_on(test);
}

struct Busy(mpsc::Sender<()>, JoinHandle<()>);

impl Busy {
    fn new() -> Self {
        let (done, wait) = mpsc::channel::<()>();
        Self(
            done,
            tokio::task::spawn_blocking(move || {
                let _ = wait.recv();
            }),
        )
    }

    async fn end(self) {
        drop(self.0);
        self.1.await.unwrap();
    }
}

#[test]
fn the_lane_goes_on_while_a_recording_is_measured() {
    run(async {
        let f = Fixture::new(LaneOptions::default(), false);
        let earlier = request("earlier", Kind::Transcribe, 10);
        let accepted = f.jobs.submit("alice", earlier.clone()).await.unwrap();

        let busy = Busy::new();
        let recording = request("recording", Kind::Transcribe, 10);
        let mut first = std::pin::pin!(f.jobs.submit("alice", recording.clone()));
        let mut second = std::pin::pin!(f.jobs.submit("alice", recording));
        pending(first.as_mut()).await;
        pending(second.as_mut()).await;

        // None of these waits for a measurement, not even the repeated submit.
        let image = f.submit("image", Kind::Image, 0).await;
        let again = f.jobs.submit("alice", earlier).await.unwrap();
        assert_eq!(again.job_id, accepted.job_id);
        let cancelled = f
            .jobs
            .cancel("alice", CancelRequest::new(image))
            .await
            .unwrap();
        assert_eq!(cancelled.status, JobStatus::Cancelled);

        busy.end().await;
        // Both were measured before either was accepted.
        let (first, second) = tokio::join!(first, second);
        assert_eq!(first.unwrap().job_id, second.unwrap().job_id);
        assert_eq!(f.jobs.live().unwrap().len(), 2);
    });
}

#[test]
fn room_and_shutdown_are_checked_after_a_recording_is_measured() {
    run(async {
        let options = LaneOptions {
            queue_depth: 1,
            ..LaneOptions::default()
        };
        for shutdown in [false, true] {
            let f = Fixture::new(options.clone(), false);
            let busy = Busy::new();
            let mut late = std::pin::pin!(f
                .jobs
                .submit("alice", request("late", Kind::Transcribe, 10)));
            pending(late.as_mut()).await;
            if shutdown {
                f.jobs.shutdown().await.unwrap();
            } else {
                // Another job got the last place.
                seed_queued(&f, "other");
            }
            busy.end().await;
            assert_eq!(
                late.await.unwrap_err().code,
                if shutdown {
                    "lane_paused"
                } else {
                    "queue_full"
                }
            );
        }
    });
}

#[test]
fn a_third_recording_waits_without_holding_up_the_lane_or_its_end() {
    run(async {
        let f = Fixture::new(LaneOptions::default(), false);
        let busy = Busy::new();
        let submit = |id| Box::pin(f.jobs.submit("alice", request(id, Kind::Transcribe, 10)));
        let mut second = submit("second");
        let mut third = submit("third");
        // The first caller leaves, but its recording still waits to be measured.
        let mut first = submit("first");
        pending(first.as_mut()).await;
        drop(first);
        pending(second.as_mut()).await;
        assert_eq!(f.jobs.0.measuring.available_permits(), 0);
        pending(third.as_mut()).await;
        f.submit("image", Kind::Image, 0).await;

        f.jobs.shutdown().await.unwrap();
        // No recording has been measured yet, so only the end of the lane can have
        // ended this wait.
        assert_eq!(third.await.unwrap_err().code, "lane_paused");
        busy.end().await;
        assert_eq!(second.await.unwrap_err().code, "lane_paused");
    });
}

/// Take a place in the queue without measuring a recording.
fn seed_queued(f: &Fixture, id: &str) {
    f.store
        .lock()
        .unwrap()
        .connection()
        .execute(
            "INSERT INTO jobs(id,principal,client_job_id,request,engine,accepted_at_ms,status,objects_linked)
             VALUES (?1,'alice',?1,?2,?3,0,'queued',1)",
            params![
                id,
                serde_json::to_string(&request(id, Kind::Transcribe, 10)).unwrap(),
                serde_json::to_string(&f.engines[0]).unwrap()
            ],
        )
        .unwrap();
}
