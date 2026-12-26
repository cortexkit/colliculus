use super::*;
use crate::engine::{
    AuthDescriptor, AuthScheme, Engine, EngineReport, EngineRequest, InvalidKeyRule,
};
use reqwest::header::{HeaderValue, RETRY_AFTER};
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    future::pending,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::Instant,
};
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, ResponseTemplate,
};

const SECOND: Duration = Duration::from_secs(1);

/// Keeps references in memory, in place of the caller's store.
#[derive(Clone, Default)]
pub(crate) struct Kept(Arc<Mutex<Vec<String>>>);

impl Kept {
    pub(crate) fn new_job(&self) -> VendorJob {
        let kept = self.0.clone();
        VendorJob::new(None, move |reference| {
            kept.lock().unwrap().push(reference.into());
            Ok(())
        })
    }

    fn only(&self) -> String {
        let kept = self.0.lock().unwrap();
        assert_eq!(kept.len(), 1, "a job is saved exactly once");
        kept[0].clone()
    }
}

fn earlier_job(reference: &str) -> VendorJob {
    VendorJob::new(Some(reference.into()), |_| {
        panic!("a job that is taken up is saved already")
    })
}

/// A server that answers the nth request with `reply(n)`, or hangs up without an
/// answer if there is none. It notes the first line of every request.
pub(crate) async fn unreliable(
    reply: impl Fn(usize) -> Option<(u16, Value)> + Send + 'static,
) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(vec![]));
    let requests = seen.clone();
    tokio::spawn(async move {
        for number in 0..usize::MAX {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 16 * 1024];
            let length = socket.read(&mut request).await.unwrap();
            let request = String::from_utf8_lossy(&request[..length]).into_owned();
            let line = request.lines().next().unwrap_or_default().to_owned();
            requests.lock().unwrap().push(line);
            let Some((status, body)) = reply(number) else {
                continue;
            };
            let body = body.to_string();
            let answer = format!(
                "HTTP/1.1 {status} Fixture\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(answer.as_bytes()).await.unwrap();
        }
    });
    (origin, seen)
}

/// What holds for every provider that is asked about its jobs. The server must be set
/// up so that a job runs to its end.
pub(crate) struct Provider<'a> {
    pub(crate) server: &'a MockServer,
    pub(crate) engine: &'a dyn Engine,
    pub(crate) request: &'a dyn Fn() -> EngineRequest,
    /// The paths of the request that starts the work and of the questions about it.
    pub(crate) start: &'a str,
    pub(crate) ask: &'a str,
    /// The method and path of the cancel, if the provider has one.
    pub(crate) cancel: Option<(&'a str, &'a str)>,
    /// Something of the request's content.
    pub(crate) content: &'a str,
}

impl Provider<'_> {
    pub(crate) async fn check(self) {
        self.a_start_without_an_answer_is_not_repeated().await;
        let reference = self.questions_without_an_answer_are_repeated().await;
        self.a_reference_is_checked_before_anything_is_sent(&reference)
            .await;
        self.a_job_that_is_given_up_leaves_its_cancel(&reference)
            .await;
    }

    async fn run(&self, job: VendorJob, slot: &CancelSlot) -> EngineReport {
        self.engine
            .run_with_cancel((self.request)().with_vendor_job(job), slot)
            .await
            .unwrap()
    }

    /// Before every other reply for these requests.
    async fn mount(&self, verb: &str, route: &str, status: u16, times: u64) {
        Mock::given(method(verb))
            .and(path(route))
            .respond_with(ResponseTemplate::new(status))
            .up_to_n_times(times)
            .with_priority(1)
            .mount(self.server)
            .await;
    }

    async fn sent(&self, verb: &str, route: &str) -> usize {
        let requests = self.server.received_requests().await.unwrap();
        requests
            .iter()
            .filter(|request| request.method.as_str() == verb && request.url.path() == route)
            .count()
    }

    async fn a_start_without_an_answer_is_not_repeated(&self) {
        self.mount("POST", self.start, 502, 1).await;
        let kept = Kept::default();
        let slot = CancelSlot::default();
        assert!(self.run(kept.new_job(), &slot).await.outcome.is_err());
        assert_eq!(self.sent("POST", self.start).await, 1);
        assert!(kept.0.lock().unwrap().is_empty());
        assert!(slot.take().is_none());
    }

    async fn questions_without_an_answer_are_repeated(&self) -> String {
        let stumbles = [502, 429, 408, 425, 503];
        for status in stumbles {
            self.mount("GET", self.ask, status, 1).await;
        }
        let kept = Kept::default();
        let slot = CancelSlot::default();
        let report = self.run(kept.new_job(), &slot).await;
        assert!(slot.take().is_none(), "nothing is left to stop");
        assert_eq!(self.sent("POST", self.start).await, 2);
        assert!(self.sent("GET", self.ask).await > stumbles.len());

        let reference = kept.only();
        assert!(reference.len() <= REFERENCE_BYTES);
        assert!(!reference.contains(self.content));
        if let Some(credential) = (self.request)().credential {
            assert!(!common::holds_key(&reference, credential.expose()));
        }

        let again = self.run(earlier_job(&reference), &slot).await;
        assert_eq!(again.outcome.unwrap(), report.outcome.unwrap());
        assert_eq!(again.vendor_request_id, report.vendor_request_id);
        assert_eq!(again.measurements, report.measurements);
        assert_eq!(
            self.sent("POST", self.start).await,
            2,
            "a job that is taken up is never started again"
        );
        reference
    }

    async fn a_reference_is_checked_before_anything_is_sent(&self, reference: &str) {
        let before = self.server.received_requests().await.unwrap().len();
        let reference: Value = serde_json::from_str(reference).unwrap();
        for address in ["ask", "result", "cancel"] {
            if reference.get(address).is_none() {
                continue;
            }
            let mut foreign = reference.clone();
            foreign[address] = json!("https://foreign.invalid/job");
            self.refuses(&foreign.to_string(), "credential_scope_mismatch")
                .await;
        }
        let mut unsafe_id = reference.clone();
        unsafe_id["id"] = json!("../other");
        self.refuses(&unsafe_id.to_string(), "internal_error").await;
        for unreadable in ["", "{}", "not JSON"] {
            self.refuses(unreadable, "internal_error").await;
        }
        assert_eq!(self.server.received_requests().await.unwrap().len(), before);
    }

    async fn refuses(&self, reference: &str, code: &str) {
        let slot = CancelSlot::default();
        let report = self.run(earlier_job(reference), &slot).await;
        let Err(EngineFailure::Passthrough(failure)) = report.outcome else {
            panic!("{reference} was not refused")
        };
        assert_eq!(failure.code, code, "{reference}");
        assert!(slot.take().is_none());
    }

    async fn a_job_that_is_given_up_leaves_its_cancel(&self, reference: &str) {
        self.mount("GET", self.ask, 403, 1).await;
        let slot = CancelSlot::default();
        let report = self.run(earlier_job(reference), &slot).await;
        assert!(report.outcome.is_err());
        let Some((verb, route)) = self.cancel else {
            assert!(slot.take().is_none());
            return;
        };
        self.mount(verb, route, 200, 1).await;
        slot.take().unwrap().await.unwrap();
        assert_eq!(self.sent(verb, route).await, 1);
    }
}

fn failure() -> EngineFailure {
    common::failure(Outcome::Unavailable, None, None, "fixture")
}

fn status(status: u16, retry_after: Option<&'static str>) -> Miss {
    let mut headers = HeaderMap::new();
    if let Some(hint) = retry_after {
        headers.insert(RETRY_AFTER, HeaderValue::from_static(hint));
    }
    Miss::from_status(StatusCode::from_u16(status).unwrap(), &headers, failure())
}

#[tokio::test(start_paused = true)]
async fn pauses_grow_to_half_a_minute_and_respect_what_the_provider_asks_for() {
    let mut answers = VecDeque::from([
        Miss::lost(failure()),
        status(502, None),
        status(429, Some("20")),
        status(503, None),
        status(500, None),
        status(408, None),
        status(425, Some("1")),
        status(429, Some("90")),
    ]);
    let mut asked = vec![];
    let start = Instant::now();
    let answer = answer(SECOND, QUESTION, || {
        asked.push((Instant::now() - start).as_secs());
        let answer = answers.pop_front();
        async { answer.map_or(Ok("result"), Err) }
    })
    .await
    .unwrap();
    assert_eq!(answer, "result");
    let pauses: Vec<_> = asked.windows(2).map(|pair| pair[1] - pair[0]).collect();
    assert_eq!(pauses, [1, 2, 20, 8, 16, 30, 30, 90]);
}

#[tokio::test(start_paused = true)]
async fn a_question_that_never_gets_an_answer_is_asked_again() {
    let asked = AtomicUsize::new(0);
    let answer = answer(SECOND, QUESTION, || async {
        if asked.fetch_add(1, Ordering::SeqCst) < 2 {
            pending::<()>().await;
        }
        Ok("result")
    })
    .await
    .unwrap();
    assert_eq!(answer, "result");
    assert_eq!(asked.into_inner(), 3);
}

#[tokio::test(start_paused = true)]
async fn a_clear_refusal_ends_the_questions_and_leaves_the_cancel() {
    for refusal in [400, 401, 403, 404, 410, 422, 302] {
        let slot = CancelSlot::default();
        slot.register(async { Ok(()) });
        let asked = AtomicUsize::new(0);
        let result = until_over(
            SECOND,
            QUESTION,
            Some(&slot),
            None,
            || async {
                asked.fetch_add(1, Ordering::SeqCst);
                Err(status(refusal, None))
            },
            |(): ()| Ok(Some(())),
        )
        .await;
        assert!(result.is_err());
        assert_eq!(asked.into_inner(), 1, "{refusal}");
        assert!(slot.take().is_some(), "the provider may still be working");
    }
}

#[tokio::test(start_paused = true)]
async fn a_job_that_is_over_leaves_nothing_to_cancel() {
    for has_failed in [false, true] {
        let slot = CancelSlot::default();
        slot.register(async { Ok(()) });
        let asked = AtomicUsize::new(0);
        let result = until_over(
            SECOND,
            QUESTION,
            Some(&slot),
            Some("accepted"),
            || async {
                Ok(match asked.fetch_add(1, Ordering::SeqCst) {
                    0 => "working",
                    _ => "over",
                })
            },
            |state| match state {
                "over" if has_failed => Err(Miss::over(failure())),
                "over" => Ok(Some("result")),
                _ => Ok(None),
            },
        )
        .await;
        assert_eq!(result.is_err(), has_failed);
        assert_eq!(asked.into_inner(), 2);
        assert!(slot.take().is_none());
    }
}

fn credential() -> EngineCredential {
    EngineCredential::new(
        *b"fixture",
        AuthDescriptor {
            header: "x-fixture".into(),
            scheme: AuthScheme::Raw,
        },
        InvalidKeyRule::Never,
    )
    .with_hosts(vec!["vendor.invalid".into()])
}

#[test]
fn a_reference_is_never_saved_with_the_key_or_beyond_its_size() {
    let credential = credential();
    let save = |ask: String| {
        let kept = Kept::default();
        Reference::new("job-1".to_owned(), ask).save(Some(&kept.new_job()), credential.expose());
        let saved = kept.0.lock().unwrap().pop();
        saved
    };
    let ask = "https://vendor.invalid/jobs/job-1";
    let saved = save(ask.into()).unwrap();
    let job = earlier_job(&saved);
    let loaded = Reference::load(Some(&job), &credential);
    assert_eq!(
        loaded.unwrap(),
        Some(Reference::new("job-1".to_owned(), ask.into()))
    );
    assert!(save(format!("{ask}?key=fixture")).is_none());
    assert!(save(format!("{ask}?{}", "x".repeat(REFERENCE_BYTES))).is_none());
}

#[test]
fn a_job_whose_reference_was_not_saved_goes_on() {
    let job = VendorJob::new(None, |_| Err(super::super::not_implemented("save")));
    Reference::new(None::<String>, "https://vendor.invalid/job".into()).save(Some(&job), b"");
    assert!(Reference::load(Some(&job), &credential())
        .unwrap()
        .is_none());
    assert!(Reference::load(None, &credential()).unwrap().is_none());
}

#[test]
fn a_reference_without_an_id_only_lacks_the_id() {
    let job = earlier_job(r#"{"ask":"https://vendor.invalid/job"}"#);
    let reference = Reference::load(Some(&job), &credential()).unwrap().unwrap();
    assert_eq!(
        reference,
        Reference::new(None::<String>, "https://vendor.invalid/job".into())
    );
}

#[test]
fn a_transcription_may_take_longer_for_a_longer_recording() {
    assert_eq!(transcription_limit(0), Duration::from_secs(15 * 60));
    let two_hours = 2 * 60 * 60 * 1000;
    assert_eq!(transcription_limit(two_hours), Duration::from_secs(45 * 60));
}
