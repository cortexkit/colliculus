use super::*;
use crate::logging::tests::{in_fresh_process, Capture};
use colliculus_engines::engine::{CancelError, CancelSlot, Fault};
use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
use tokio::sync::Notify;
use tracing_subscriber::prelude::*;
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, ResponseTemplate,
};

const CANCEL_PATH: &str = "/requests/fixture-request/cancel";

struct DropSignal(Arc<AtomicBool>);

impl Drop for DropSignal {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

struct QueuedEngine {
    ready: Notify,
    complete: Notify,
    poll_dropped: Arc<AtomicBool>,
    hook_dropped: Arc<AtomicBool>,
    got_reply: Arc<AtomicBool>,
    cancel_url: String,
}

impl QueuedEngine {
    fn new(server: &MockServer) -> Self {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        Self {
            ready: Notify::new(),
            complete: Notify::new(),
            poll_dropped: Arc::default(),
            hook_dropped: Arc::default(),
            got_reply: Arc::default(),
            cancel_url: format!("{}{CANCEL_PATH}", server.uri()),
        }
    }
}

#[async_trait]
impl Engine for QueuedEngine {
    async fn decoded_duration_ms(&self, _: &EngineRequest) -> Result<u64, Refusal> {
        Ok(1_000)
    }

    async fn run_with_cancel(
        &self,
        request: EngineRequest,
        slot: &CancelSlot,
    ) -> Result<EngineReport, Refusal> {
        let _poll = DropSignal(self.poll_dropped.clone());
        let hook = DropSignal(self.hook_dropped.clone());
        let got_reply = self.got_reply.clone();
        let poll_dropped = self.poll_dropped.clone();
        let url = self.cancel_url.clone();
        slot.register(async move {
            let _hook = hook;
            assert!(
                poll_dropped.load(Ordering::SeqCst),
                "vendor cancel started before poll task joined"
            );
            let response = reqwest::Client::builder()
                .no_proxy()
                .build()
                .unwrap()
                .put(url)
                .send()
                .await
                .map_err(|_| CancelError::Unavailable(None))?;
            assert_eq!(response.status().as_u16(), 202);
            got_reply.store(true, Ordering::SeqCst);
            Ok(())
        });
        self.ready.notify_one();
        self.complete.notified().await;
        let output = TranscribeOutput::new("complete".into(), vec![], false);
        Ok(EngineReport::new(
            Ok(JobOutput::Transcribe(output)),
            None,
            None,
            request.decoded_duration_ms,
        ))
    }
}

#[tokio::test]
async fn cancel_answers_before_the_vendor_and_shutdown_joins_the_put() {
    let server = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path(CANCEL_PATH))
        .respond_with(
            ResponseTemplate::new(202)
                .set_delay(Duration::from_secs(1))
                .set_body_json(json!({"status":"CANCELLATION_REQUESTED"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let engine = Arc::new(QueuedEngine::new(&server));
    let f = Fixture::new(engine.clone(), "openai", false, Config::default()).await;
    let id = f.submit().await;
    tokio::time::timeout(Duration::from_secs(3), engine.ready.notified())
        .await
        .unwrap();
    let cancel = f
        .services
        .jobs
        .cancel("alice", CancelRequest::new(id.clone()));
    let answer = tokio::time::timeout(Duration::from_secs(3), cancel)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(answer.status, JobStatus::Cancelled);
    assert!(!engine.got_reply.load(Ordering::SeqCst));
    f.services
        .jobs
        .cancel("alice", CancelRequest::new(id.clone()))
        .await
        .unwrap();
    assert_eq!(f.status(&id).await.status, JobStatus::Cancelled);
    f.services.jobs.shutdown().await.unwrap();
    assert!(engine.got_reply.load(Ordering::SeqCst));
    assert!(engine.hook_dropped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn normal_completion_drops_the_vendor_cancel_hook_without_a_put() {
    let server = MockServer::start().await;
    let engine = Arc::new(QueuedEngine::new(&server));
    let f = Fixture::new(engine.clone(), "openai", false, Config::default()).await;
    let id = f.submit().await;
    tokio::time::timeout(Duration::from_secs(3), engine.ready.notified())
        .await
        .unwrap();
    engine.complete.notify_one();
    tokio::time::timeout(Duration::from_secs(3), async {
        while f.status(&id).await.status != JobStatus::Done {
            f.settle().await;
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(engine.hook_dropped.load(Ordering::SeqCst));
    let answer = f
        .services
        .jobs
        .cancel("alice", CancelRequest::new(id))
        .await
        .unwrap();
    assert_eq!(answer.status, JobStatus::Done);
    f.services.jobs.shutdown().await.unwrap();
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn both_job_deadline_and_vendor_timeout_queue_a_vendor_cancel() {
    for (deadline, due, failure) in [
        (Some(10), 10, "deadline_exceeded"),
        (None, 1_000, "vendor_unavailable"),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("PUT"))
            .and(path(CANCEL_PATH))
            .respond_with(ResponseTemplate::new(202))
            .expect(1)
            .mount(&server)
            .await;
        let engine = Arc::new(QueuedEngine::new(&server));
        let f = Fixture::new(
            engine.clone(),
            "openai",
            false,
            Config {
                vendor_timeout_s: 1,
                ..Config::default()
            },
        )
        .await;
        let mut job = request();
        job.deadline_ms = deadline;
        let id = f.services.jobs.submit("alice", job).await.unwrap().job_id;
        tokio::time::timeout(Duration::from_secs(3), engine.ready.notified())
            .await
            .unwrap();
        f.advance_jobs(due).await;
        assert_eq!(f.status(&id).await.failure.unwrap().code, failure);
        f.services.jobs.shutdown().await.unwrap();
        assert!(engine.got_reply.load(Ordering::SeqCst));
    }
}

/// Leaves a cancel behind whose connection fails at the proxy.
#[derive(Default)]
struct UnreachableEngine(Notify);

#[async_trait]
impl Engine for UnreachableEngine {
    async fn decoded_duration_ms(&self, _: &EngineRequest) -> Result<u64, Refusal> {
        Ok(1_000)
    }

    async fn run_with_cancel(
        &self,
        _: EngineRequest,
        slot: &CancelSlot,
    ) -> Result<EngineReport, Refusal> {
        slot.register(async { Err(CancelError::Unavailable(Some(Fault::ProxyUnreachable))) });
        self.0.notify_one();
        std::future::pending().await
    }
}

#[tokio::test]
async fn a_failed_vendor_cancel_logs_whose_fault_it_was() {
    if !in_fresh_process(
        "attempt::tests::vendor_cancel::a_failed_vendor_cancel_logs_whose_fault_it_was",
    ) {
        return;
    }
    let capture = Capture::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(capture.clone()))
        .unwrap();
    let engine = Arc::new(UnreachableEngine::default());
    let f = Fixture::new(engine.clone(), "openai", false, Config::default()).await;
    let id = f.submit().await;
    tokio::time::timeout(Duration::from_secs(3), engine.0.notified())
        .await
        .unwrap();
    f.services
        .jobs
        .cancel("alice", CancelRequest::new(id.clone()))
        .await
        .unwrap();
    f.services.jobs.shutdown().await.unwrap();
    let lines = capture.0.lock().unwrap();
    let line = lines
        .iter()
        .find(|line| {
            line.get("message")
                .is_some_and(|text| text == "vendor cancel unavailable")
        })
        .expect("the failed cancel is logged");
    assert_eq!(line["job_id"], id);
    assert_eq!(line["reason"], "proxy_unreachable");
}
