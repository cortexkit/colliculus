use super::{lapsed, route_refusal, unavailable, Groups};
use crate::peers::RoutingClient;
use colliculus_core::{
    clock::Clock,
    routing::{
        check_renewal,
        other_key::{self, KeepGrant, Replacement},
        report_refusal, served_observation, AdmissionState, AdmissionWork, ObserveDelivery,
        ReportRefusal, RoutingService, ADMISSION_ANSWER, LATE_REPORTS_MS, REPORT_WAIT_MS,
    },
};
use cortexkit_role_media::errors::{routing_refusal_class, Failure, Refusal, RefusalClass};
use cortexkit_role_routing::{
    account::{AccountForAnswer, AccountForRequest, AccountMode, ExpectedPin},
    engine_measurements::{EngineMeasurementAnswer, EngineReportRequest},
    observe::{AccountObserveRequest, ObserveKind},
};
use futures_util::{future::BoxFuture, stream::FuturesUnordered, FutureExt, StreamExt};
use std::{
    collections::HashMap,
    future::{pending, Future},
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::{self, Instant},
};

/// How long the last reports about a job are tried whose permission ran out before the
/// job ended. Nothing else ends the tries then, and nobody waits for them.
const LAST_REPORTS_MS: u64 = 10 * 60 * 1_000;

pub(super) type Reply<T> = oneshot::Sender<Result<T, Refusal>>;
type Grant = Result<AccountForAnswer, Refusal>;

pub(super) enum Command {
    Admit(Box<AccountForRequest>, Instant, Reply<AccountForAnswer>),
    OtherKey(Replacement, KeepGrant, Reply<AccountForAnswer>),
    Live(String, Reply<AccountForAnswer>),
    Observe(Box<AccountObserveRequest>, Reply<ObserveDelivery>),
    Served(String, Reply<()>),
    Release(Box<AccountObserveRequest>, oneshot::Sender<()>),
    Speed(Box<EngineReportRequest>, Reply<EngineMeasurementAnswer>),
    Close,
}

pub(super) struct Settings {
    pub client: RoutingClient,
    pub clock: Arc<dyn Clock>,
    pub work: Option<Weak<dyn AdmissionWork>>,
    pub renewal_retry_ms: u64,
    pub groups: Groups,
}

async fn bounded<T>(
    limit: Duration,
    call: impl Future<Output = Result<T, Refusal>>,
) -> Result<T, Refusal> {
    time::timeout(limit, call)
        .await
        .unwrap_or_else(|_| Err(unavailable()))
}

impl Settings {
    async fn report(&self, request: AccountObserveRequest) -> Result<ObserveDelivery, Refusal> {
        let limit = Duration::from_millis(REPORT_WAIT_MS);
        bounded(limit, self.client.account_observe(request)).await
    }

    async fn takes_success(&self) -> bool {
        if matches!(self.groups, Groups::Ask(_)) {
            let limit = Duration::from_millis(REPORT_WAIT_MS);
            let _ = time::timeout(limit, self.groups.list()).await;
        }
        self.groups.support_success()
    }
}

type Tasks<T> = FuturesUnordered<BoxFuture<'static, T>>;

enum Done {
    Admit(Box<AccountForRequest>, Reply<AccountForAnswer>, Box<Grant>),
    OtherKey(
        Replacement,
        KeepGrant,
        Box<AccountForRequest>,
        Reply<AccountForAnswer>,
        Option<Box<AccountForAnswer>>,
    ),
    Unknown(BoxFuture<'static, ()>),
    Renew(String, Box<Grant>),
    /// The permission ran out. True means that the job goes on without it.
    Lapsed(String, bool),
    Release(String),
    Other,
}

struct Admission {
    request: AccountForRequest,
    answer: AccountForAnswer,
    answered_at: u64,
    started: bool,
    served: bool,
    validity: watch::Sender<u64>,
    renew_at: Option<u64>,
    renewing: bool,
    renewals: u64,
    last_refusal: Option<String>,
    /// The permission has run out, and the job owner is told.
    lapsing: bool,
    /// The provider has accepted the job, so only reports are left to send.
    outlived: bool,
    release: Option<Vec<oneshot::Sender<()>>>,
    /// Ends when the latest report no longer keeps back the one after it.
    last_report: Option<oneshot::Receiver<()>>,
}

/// A report's place among those of its admission.
struct Turn {
    before: Option<oneshot::Receiver<()>>,
    /// Dropped when the next report may go.
    next: oneshot::Sender<()>,
}

impl Admission {
    fn new(request: AccountForRequest, answer: AccountForAnswer, now: u64) -> Self {
        let (validity, _) = watch::channel(answer.pin.admission_valid_until_ms);
        let mut row = Self {
            request,
            answer,
            answered_at: now,
            started: false,
            served: false,
            validity,
            renew_at: None,
            renewing: false,
            renewals: 0,
            last_refusal: None,
            lapsing: false,
            outlived: false,
            release: None,
            last_report: None,
        };
        row.schedule_renewal();
        row
    }

    /// Keeps the admission for the reports about a job that goes on without it.
    fn outlive(&mut self, now: u64) {
        self.lapsing = false;
        self.outlived = true;
        self.started = true;
        self.renew_at = None;
        self.validity
            .send_replace(now.saturating_add(LATE_REPORTS_MS));
    }

    fn expires_at(&self) -> u64 {
        *self.validity.borrow()
    }

    fn turn(&mut self) -> Turn {
        let (next, last_report) = oneshot::channel();
        Turn {
            before: self.last_report.replace(last_report),
            next,
        }
    }

    fn schedule_renewal(&mut self) {
        let end = if self.started {
            self.answer.pin.lease_valid_until_ms
        } else {
            self.answer.pin.admission_valid_until_ms
        };
        self.validity.send_replace(end);
        let remaining = end.saturating_sub(self.answered_at);
        self.renew_at = (remaining > 1).then(|| self.answered_at + remaining / 2);
    }

    fn lapse_failure(&self) -> Failure {
        if let Some(code) = &self.last_refusal {
            Failure::new(
                "routing_refused".into(),
                routing_refusal_class(code),
                "routing admission expired after a refusal".into(),
            )
            .with_detail([("routing_code".into(), code.clone())].into())
        } else {
            Failure::new(
                "admission_lapsed".into(),
                RefusalClass::Transient,
                "routing admission expired without a renewal answer".into(),
            )
        }
    }
}

struct Service {
    settings: Arc<Settings>,
    admissions: HashMap<String, Admission>,
    active: Tasks<Done>,
    late: Tasks<()>,
    closing: bool,
}

pub(super) async fn run(
    mut inbox: mpsc::UnboundedReceiver<Command>,
    finished: watch::Sender<bool>,
    settings: Settings,
    accepted: Option<(AccountForRequest, AccountForAnswer)>,
) {
    let mut service = Service {
        settings: Arc::new(settings),
        admissions: HashMap::new(),
        active: Tasks::new(),
        late: Tasks::new(),
        closing: false,
    };
    if let Some((request, answer)) = accepted {
        let now = service.settings.clock.now_ms();
        let id = answer.admission.id.clone();
        let mut row = Admission::new(request, answer, now);
        row.outlive(now);
        service.admissions.insert(id, row);
    }
    let mut disconnected = false;
    loop {
        // If the last sender disappears, no job can use these admissions.
        // Drain handed-off reports, but don't keep unused pins alive.
        let allow_renewal = !inbox.is_closed();
        service.run_due(allow_renewal);
        if service.closing
            && service.admissions.is_empty()
            && service.active.is_empty()
            && inbox.is_empty()
        {
            // Give replies already at hand one chance to release their grant.
            // Requests still in flight after their deadline, and any resulting
            // releases, never delay close.
            while service.late.next().now_or_never().flatten().is_some() {}
            break;
        }
        let next_timer = service.next_timer(allow_renewal);
        let clock = service.settings.clock.clone();
        tokio::select! {
            done = service.active.next(), if !service.active.is_empty() => {
                service.complete(done.expect("a nonempty task set"));
            }
            _ = service.late.next(), if !service.late.is_empty() => {}
            command = inbox.recv(), if !disconnected => match command {
                Some(command) => service.handle(command),
                None => {
                    disconnected = true;
                    service.closing = true;
                }
            },
            _ = wait_until(clock.as_ref(), next_timer) => {}
        }
    }
    drop(service);
    drop(inbox);
    let _ = finished.send(true);
}

async fn wait_until(clock: &dyn Clock, due: Option<u64>) {
    let Some(due) = due else {
        return pending().await;
    };
    while let Some(remaining) = due.checked_sub(clock.now_ms()).filter(|ms| *ms != 0) {
        time::sleep(Duration::from_millis(remaining)).await;
    }
}

async fn pin_expired(clock: &dyn Clock, mut validity: watch::Receiver<u64>) {
    loop {
        let until = *validity.borrow_and_update();
        tokio::select! {
            biased;
            changed = validity.changed() => if changed.is_err() {
                wait_until(clock, Some(until)).await;
                return;
            },
            _ = wait_until(clock, Some(until)) => return,
        }
    }
}

fn release_request(id: &str, now: u64) -> AccountObserveRequest {
    AccountObserveRequest::new(format!("{id}/finished"), ObserveKind::RunFinished)
        .with_admission_id(id)
        .with_observed_at_ms(now)
}

impl Service {
    fn handle(&mut self, command: Command) {
        let settings = self.settings.clone();
        match command {
            Command::Close => self.closing = true,
            Command::Admit(request, deadline, reply) => self.admit(request, deadline, reply),
            Command::OtherKey(replacement, keep, reply) => self.other_key(replacement, keep, reply),
            Command::Live(job, reply) => {
                let result = self
                    .admissions
                    .values()
                    .find(|row| {
                        row.request.conversation_key == job
                            && row.release.is_none()
                            && !row.outlived
                            && settings.clock.now_ms() < row.expires_at()
                    })
                    .map(|row| row.answer.clone())
                    .ok_or_else(lapsed);
                let _ = reply.send(result);
            }
            Command::Observe(request, reply) => self.observe(*request, reply),
            Command::Served(id, reply) => self.served(&id, reply),
            Command::Release(request, reply) => self.release(*request, reply),
            Command::Speed(request, reply) => self.active.push(
                async move {
                    let limit = Duration::from_millis(REPORT_WAIT_MS);
                    let _ =
                        reply.send(bounded(limit, settings.client.engine_report(*request)).await);
                    Done::Other
                }
                .boxed(),
            ),
        }
    }

    fn other_key(&self, replacement: Replacement, keep: KeepGrant, reply: Reply<AccountForAnswer>) {
        let Some(old) = self
            .admissions
            .get(&replacement.current_id)
            .filter(|row| self.can_replace(row))
        else {
            let _ = reply.send(Err(lapsed()));
            return;
        };
        let question = Box::new(replacement.question(&old.request));
        let settings = self.settings.clone();
        self.active.push(async move {
            let client = settings.client.clone();
            let outbound = (*question).clone();
            let mut answer = async move { other_key::ask(&client, outbound).await }.boxed();
            tokio::select! {
                biased;
                _ = time::sleep_until(replacement.until) => {
                    let _ = reply.send(Err(unavailable()));
                    // A late answer may still hold a pin, but must never take
                    // the place of the job's known admission.
                    Done::Unknown(async move {
                        if answer.await.is_some() {
                            other_key::release(&settings.client, replacement.can_release, &question.admission_id).await;
                        }
                    }.boxed())
                }
                grant = &mut answer => Done::OtherKey(replacement, keep, question, reply, grant.map(Box::new)),
            }
        }.boxed());
    }

    fn can_replace(&self, row: &Admission) -> bool {
        !self.closing
            && !row.started
            && !row.outlived
            && !row.lapsing
            && row.release.is_none()
            && self.settings.clock.now_ms() < row.expires_at()
    }

    fn admit(
        &self,
        request: Box<AccountForRequest>,
        deadline: Instant,
        reply: Reply<AccountForAnswer>,
    ) {
        if self.closing {
            let _ = reply.send(Err(unavailable()));
            return;
        }
        if let Some(row) = self
            .admissions
            .values()
            .find(|row| row.request.admission_id == request.admission_id)
        {
            let result = if row.request.same_body(&request)
                && row.release.is_none()
                && self.settings.clock.now_ms() < row.expires_at()
            {
                Ok(row.answer.clone())
            } else {
                Err(route_refusal(lapsed()))
            };
            let _ = reply.send(result);
            return;
        }
        let settings = self.settings.clone();
        self.active.push(
            async move {
                if Instant::now() >= deadline {
                    let _ = reply.send(Err(unavailable()));
                    return Done::Other;
                }
                let client = settings.client.clone();
                let outbound = (*request).clone();
                let mut answer = async move { client.account_for(outbound).await }.boxed();
                tokio::select! {
                    biased;
                    _ = time::sleep_until(deadline) => {
                        let _ = reply.send(Err(unavailable()));
                        // This future already sent the request. Keep polling it,
                        // but do not save or renew a grant arriving after the bound.
                        Done::Unknown(async move {
                            if let Ok(grant) = answer.await {
                                late_release(settings, grant).await;
                            }
                        }.boxed())
                    }
                    result = &mut answer => Done::Admit(request, reply, Box::new(result)),
                }
            }
            .boxed(),
        );
    }

    fn complete(&mut self, done: Done) {
        match done {
            Done::Admit(request, reply, result) => match *result {
                Ok(grant) => {
                    let id = grant.admission.id.clone();
                    let now = self.settings.clock.now_ms();
                    if now >= grant.pin.admission_valid_until_ms {
                        let _ = reply.send(Err(route_refusal(lapsed())));
                        self.late.push(late_release(self.settings.clone(), grant));
                    } else if reply.send(Ok(grant.clone())).is_err() {
                        self.late.push(late_release(self.settings.clone(), grant));
                    } else {
                        self.admissions
                            .insert(id, Admission::new(*request, grant, now));
                    }
                }
                Err(mut refusal) => {
                    if refusal.detail.retry_after_ms.is_none() {
                        refusal.detail.retry_after_ms = retry_at(&refusal)
                            .map(|until| until.saturating_sub(self.settings.clock.now_ms()));
                    }
                    let _ = reply.send(Err(route_refusal(refusal)));
                }
            },
            Done::Unknown(late) => self.late.push(late),
            Done::OtherKey(replacement, keep, question, reply, grant) => {
                let Some(grant) = grant else {
                    let _ = reply.send(Err(unavailable()));
                    return;
                };
                let now = self.settings.clock.now_ms();
                let kept = !reply.is_closed()
                    && replacement.accepts(&question, &grant, now)
                    && self
                        .admissions
                        .get(&replacement.current_id)
                        .is_some_and(|row| self.can_replace(row))
                    && keep(&grant);
                let (unused, result) = if kept {
                    self.admissions.insert(
                        grant.admission.id.clone(),
                        Admission::new(*question, (*grant).clone(), now),
                    );
                    self.admissions.remove(&replacement.current_id);
                    (replacement.current_id, Ok(*grant))
                } else {
                    (question.admission_id, Err(lapsed()))
                };
                let settings = self.settings.clone();
                self.active.push(
                    async move {
                        let _ = time::timeout_at(
                            replacement
                                .until
                                .min(Instant::now() + Duration::from_millis(REPORT_WAIT_MS)),
                            other_key::release(&settings.client, replacement.can_release, &unused),
                        )
                        .await;
                        let _ = reply.send(result);
                        Done::Other
                    }
                    .boxed(),
                );
            }
            Done::Renew(id, result) => self.renewed(&id, *result),
            Done::Lapsed(id, goes_on) => {
                let now = self.settings.clock.now_ms();
                if goes_on {
                    if let Some(row) = self.admissions.get_mut(&id) {
                        row.outlive(now);
                    }
                } else {
                    self.admissions.remove(&id);
                }
            }
            Done::Release(id) => {
                if let Some(mut row) = self.admissions.remove(&id) {
                    for waiter in row.release.take().unwrap_or_default() {
                        let _ = waiter.send(());
                    }
                }
            }
            Done::Other => {}
        }
    }

    fn observe(&mut self, request: AccountObserveRequest, reply: Reply<ObserveDelivery>) {
        let Some(row) = request
            .admission_id
            .as_ref()
            .and_then(|id| self.admissions.get_mut(id))
        else {
            let _ = reply.send(Err(lapsed()));
            return;
        };
        if row.release.is_some() || self.settings.clock.now_ms() >= row.expires_at() {
            let _ = reply.send(Err(lapsed()));
            return;
        }
        if request.kind == ObserveKind::AdmissionStarted && !row.started {
            row.started = true;
            row.schedule_renewal();
        }
        let settings = self.settings.clone();
        let validity = row.validity.subscribe();
        let turn = row.turn();
        self.active.push(
            async move {
                deliver(settings, request, validity, Some(reply), turn).await;
                Done::Other
            }
            .boxed(),
        );
    }

    fn served(&mut self, id: &str, reply: Reply<()>) {
        let Some(row) = self
            .admissions
            .get_mut(id)
            .filter(|row| row.release.is_none())
        else {
            let _ = reply.send(Err(lapsed()));
            return;
        };
        let offers = match &self.settings.groups {
            Groups::Held(_) => self.settings.groups.support_success(),
            // It is asked below, when the report's turn has come.
            Groups::Ask(_) => true,
        };
        if offers && !row.served {
            row.served = true;
            let settings = self.settings.clone();
            let validity = row.validity.subscribe();
            let request = served_observation(&row.answer, settings.clock.now_ms());
            let turn = row.turn();
            self.active.push(
                async move {
                    if settings.takes_success().await {
                        deliver(settings, request, validity, None, turn).await;
                    }
                    Done::Other
                }
                .boxed(),
            );
        }
        let _ = reply.send(Ok(()));
    }

    fn release(&mut self, request: AccountObserveRequest, reply: oneshot::Sender<()>) {
        let id = request
            .admission_id
            .clone()
            .expect("release requests carry an admission id");
        let now = self.settings.clock.now_ms();
        if self.admissions.get(&id).is_some_and(|row| row.lapsing) {
            // The job ends because its permission ran out. Routing knows about that.
            self.admissions.remove(&id);
        }
        let Some(row) = self.admissions.get_mut(&id) else {
            let _ = reply.send(());
            return;
        };
        if row.outlived && row.release.is_none() {
            row.validity
                .send_replace(now.saturating_add(LAST_REPORTS_MS));
        }
        if let Some(waiters) = &mut row.release {
            waiters.push(reply);
            return;
        }
        row.release = Some(vec![reply]);
        let settings = self.settings.clone();
        let validity = row.validity.subscribe();
        let turn = row.turn();
        self.active.push(
            async move {
                deliver(settings, request, validity, None, turn).await;
                Done::Release(id)
            }
            .boxed(),
        );
    }

    fn next_timer(&self, allow_renewal: bool) -> Option<u64> {
        self.admissions
            .values()
            .filter(|row| row.release.is_none() && !row.lapsing)
            .map(|row| {
                if row.renewing || !allow_renewal {
                    row.expires_at()
                } else {
                    row.expires_at().min(row.renew_at.unwrap_or(u64::MAX))
                }
            })
            .min()
    }

    fn run_due(&mut self, allow_renewal: bool) {
        let now = self.settings.clock.now_ms();
        let work = self.settings.work.as_ref().and_then(Weak::upgrade);
        self.admissions.retain(|id, row| {
            if row.release.is_some() || row.lapsing || now < row.expires_at() {
                return true;
            }
            let Some(work) = work.clone().filter(|_| !row.outlived) else {
                return false;
            };
            row.lapsing = true;
            let id = id.clone();
            let job_id = row.request.conversation_key.clone();
            let failure = row.lapse_failure();
            let grant = row.answer.clone();
            let settings = self.settings.clone();
            // Job finalization may take the lane gate and hand a release back to us.
            // Keep the coordinator responsive during it.
            self.active.push(
                async move {
                    if matches!(
                        work.admission_state(&job_id).await,
                        Ok(AdmissionState::Missing)
                    ) {
                        // There is no job to fail. The coordinator owns this
                        // release even if the late submit also hands it back.
                        late_release(settings, grant).await;
                        return Done::Lapsed(id, false);
                    }
                    let ended = work.fail_admission(&job_id, failure).await;
                    if let Err(error) = &ended {
                        tracing::warn!(
                            code = error.code,
                            "could not fail a job with an expired admission"
                        );
                    }
                    let state = work.admission_state(&job_id).await;
                    Done::Lapsed(id, matches!(state, Ok(AdmissionState::Accepted)))
                }
                .boxed(),
            );
            true
        });
        if !allow_renewal {
            return;
        }
        for (id, row) in &mut self.admissions {
            if row.release.is_some()
                || row.lapsing
                || row.renewing
                || row.renew_at.is_none_or(|due| now < due)
            {
                continue;
            }
            row.renew_at = None;
            row.renewing = true;
            row.renewals += 1;
            let mut request = row.request.clone();
            request.mode = Some(AccountMode::Renew);
            request.decision_id = None;
            request.other_key = None;
            request.expected_pin = Some(ExpectedPin {
                id: row.answer.pin.id.clone(),
                generation: row.answer.pin.generation,
            });
            request.admission_id = format!("{}/renew/{}", row.request.admission_id, row.renewals);
            let id = id.clone();
            let settings = self.settings.clone();
            let validity = row.validity.subscribe();
            self.active.push(
                async move {
                    let grant = tokio::select! {
                        biased;
                        _ = pin_expired(settings.clock.as_ref(), validity) => Err(lapsed()),
                        reply = bounded(ADMISSION_ANSWER, settings.client.account_for(request)) => reply,
                    };
                    Done::Renew(id, Box::new(grant))
                }
                .boxed(),
            );
        }
    }

    fn renewed(&mut self, id: &str, grant: Grant) {
        let now = self.settings.clock.now_ms();
        let Some(row) = self
            .admissions
            .get_mut(id)
            // An answer that was on its way when the permission ran out comes too late:
            // the job goes on without one, and the row only waits for its reports.
            .filter(|row| row.release.is_none() && !row.outlived && now < row.expires_at())
        else {
            return;
        };
        row.renewing = false;
        match grant.and_then(|answer| check_renewal(&row.answer, answer)) {
            Ok(mut answer) => {
                answer.admission.id = id.into();
                row.answer = answer;
                row.answered_at = now;
                row.last_refusal = None;
                row.schedule_renewal();
            }
            Err(error) => {
                if let Some(code) = error
                    .detail
                    .members
                    .get("routing_code")
                    .and_then(|value| value.as_str())
                {
                    row.last_refusal = Some(code.into());
                }
                let retry = retry_at(&error)
                    .filter(|due| *due > now)
                    .unwrap_or_else(|| now.saturating_add(self.settings.renewal_retry_ms));
                row.renew_at = (retry < row.expires_at()).then_some(retry);
            }
        }
    }
}

fn retry_at(error: &Refusal) -> Option<u64> {
    ["until_ms", "reset_at_ms"]
        .iter()
        .find_map(|key| error.detail.members.get(*key)?.as_u64())
}

fn late_release(settings: Arc<Settings>, grant: AccountForAnswer) -> BoxFuture<'static, ()> {
    async move {
        let request = release_request(&grant.admission.id, settings.clock.now_ms());
        // A late grant was never usable by the lane. Don't renew it, retry
        // the release, or make closure wait for this best-effort report.
        let _ = settings.report(request).await;
    }
    .boxed()
}

/// Sends one report until routing takes it or the pin expires. The reports of an
/// admission go out in their order: each waits for the first answer to the one
/// before it, and longer while routing says that it can't take that one yet.
async fn deliver(
    settings: Arc<Settings>,
    request: AccountObserveRequest,
    validity: watch::Receiver<u64>,
    mut first_reply: Option<Reply<ObserveDelivery>>,
    turn: Turn,
) {
    let mut expired = std::pin::pin!(pin_expired(settings.clock.as_ref(), validity));
    if let Some(mut before) = turn.before {
        if matches!(before.try_recv(), Err(oneshot::error::TryRecvError::Empty)) {
            // The report is in this coordinator's hands now, and the caller goes on.
            if let Some(reply) = first_reply.take() {
                let _ = reply.send(Ok(ObserveDelivery::Published { duplicate: false }));
            }
            let waited_out = tokio::select! {
                // First: a report that is kept back ends with the pin too.
                biased;
                _ = &mut expired => true,
                _ = before => false,
            };
            if waited_out {
                // Every report gets one try, even when the pin expired while it
                // stood behind another one.
                let _ = settings.report(request).await;
                return;
            }
        }
    }
    let mut next = Some(turn.next);
    let mut kept = false;
    let delivery = async {
        loop {
            let mut retry_at = Instant::now() + Duration::from_millis(REPORT_WAIT_MS);
            let result = settings.report(request.clone()).await;
            let answered = result.is_ok();
            let refused = result.as_ref().err().map(report_refusal);
            if let Some(reply) = first_reply.take() {
                let _ = reply.send(result);
            }
            if answered {
                return;
            }
            match refused {
                Some(ReportRefusal::Later(wait)) => {
                    kept = true;
                    if let Some(wait) = wait {
                        retry_at = Instant::now() + Duration::from_millis(wait);
                    }
                }
                // Once routing asked for the report again, a lost try keeps its place.
                Some(ReportRefusal::Unclear) if kept => {}
                _ => drop(next.take()),
            }
            time::sleep_until(retry_at).await;
        }
    };
    tokio::select! {
        biased;
        _ = &mut expired => {},
        _ = delivery => {},
    }
    if let Some(reply) = first_reply {
        let _ = reply.send(Err(lapsed()));
    }
}
