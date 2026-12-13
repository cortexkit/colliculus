use async_trait::async_trait;
use colliculus_core::{
    clock::Clock,
    jobs::{
        EngineBinding, JobService, Jobs, ToolCall, ToolJobSnapshot, ToolSubmission, TOOL_PRINCIPAL,
    },
    objects::Objects,
    routing::AdmissionWork,
};
use cortexkit_role_media::{
    bias::MediaPrivacy,
    describe::Kind,
    jobs::{ImageInput, JobStatus, StatusRequest},
};
use cortexkit_role_routing::{
    select_engine::{EngineRequirements, Privacy},
    select_media::{MediaRequirements, SelectMediaAnswer, SelectMediaRequest},
};
use futures_util::{
    future::{BoxFuture, Shared},
    FutureExt,
};
use serde_json::Value;
use std::{
    future::Future,
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};
use subc_protocol::{
    scope::{ScopeSelector, ScopeStamp},
    ErrorBody,
};
use tokio::time::{sleep, sleep_until, Instant};

use crate::{
    config::{Config, ImageApproval},
    peers::PeerTransport,
    routing::ScopedRoutingHandle,
};

mod arguments;
mod artifacts;
mod consent;
mod delivery;
mod jobs;
mod outcome;
mod peers;
mod release;
#[cfg(test)]
pub(super) mod tests;

use arguments::Arguments;
pub(super) use arguments::{catalog_tool, guide, manifest_tool, TAG};
use outcome::{Code, ImageError, PositionFailure, Spend};
use peers::{Peers, Preflight};

pub(super) const NAME: &str = "generate_image";
pub(super) const CAPABILITY: &str = "image-generate/v1";
use release::JOB_BUDGET;
const POLL_TERMINAL: Duration = Duration::from_millis(100);

#[derive(Clone)]
pub(super) struct Cancel(Shared<BoxFuture<'static, ()>>);

impl Cancel {
    pub(super) fn new(cancelled: impl Future<Output = ()> + Send + 'static) -> Self {
        Self(cancelled.boxed().shared())
    }

    pub(super) async fn wait(&self) {
        self.0.clone().await
    }

    pub(super) fn is_cancelled(&self) -> bool {
        self.wait().now_or_never().is_some()
    }
}

struct Subject {
    scope: ScopeSelector,
    agent: String,
    /// The stamp's project, when the route carries one, so project spend limits
    /// see the images an Alfonso makes for that project.
    project: Option<String>,
    worker: bool,
}

impl Subject {
    fn admit(stamp: Option<&ScopeStamp>) -> Result<Self, Code> {
        let stamp = stamp.ok_or(Code::NotAdmitted)?;
        let attributes = &stamp.attributes;
        let (agent, worker) = match (
            &attributes.agent_id,
            &attributes.on_behalf_of_agent,
            &attributes.run_id,
        ) {
            (Some(agent), None, None) => (agent, false),
            (None, Some(agent), Some(run)) if !run.trim().is_empty() => (agent, true),
            _ => return Err(Code::NotAdmitted),
        };
        if agent.trim().is_empty() {
            return Err(Code::NotAdmitted);
        }
        Ok(Self {
            scope: ScopeSelector::new(
                stamp.owner.clone(),
                &stamp.scope_ref,
                Some(stamp.scope_epoch),
            ),
            agent: agent.clone(),
            project: stamp.project_id.clone(),
            worker,
        })
    }
}

pub(super) struct Lane {
    pub jobs: Arc<Jobs>,
    pub objects: Arc<Objects>,
    pub bindings: Arc<RwLock<Vec<EngineBinding>>>,
    #[cfg(test)]
    pub pause_after_first_submit: Option<Arc<tokio::sync::Notify>>,
}

pub(super) struct ImageTools {
    config: Config,
    clock: Arc<dyn Clock>,
    lane: Lane,
    peers: Arc<dyn Peers>,
    delivery: Arc<dyn Delivery>,
}

#[async_trait]
pub(super) trait Delivery: Send + Sync {
    /// Return the serialized reply, or one failure per position if no image
    /// was delivered. The caller adds retryability and snapshot spend.
    async fn deliver(
        &self,
        input: DeliveryInput,
        cancelled: &Cancel,
    ) -> Result<Delivered, Vec<PositionFailure>>;
}

pub(super) struct DeliveryInput {
    pub prompt: String,
    pub title: Option<String>,
    pub positions: Vec<Position>,
    /// None for worker runs, which must not create artifacts.
    pub artifacts: Option<Arc<dyn PeerTransport>>,
    pub reply_mode: ReplyMode,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ReplyMode {
    Media,
    LegacyText,
}

impl ReplyMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Media => "tool-result/v1",
            Self::LegacyText => "legacy_text",
        }
    }
}

pub(super) enum Position {
    Done(ToolJobSnapshot),
    Failed(PositionFailure),
}

pub(super) struct Delivered {
    pub reply: Vec<u8>,
    pub artifact_ids: Vec<String>,
}

impl ImageTools {
    pub(super) fn daemon(
        config: Config,
        clock: Arc<dyn Clock>,
        lane: Lane,
        consumer: Arc<subc_client_rs::consumer::SubcConsumer>,
    ) -> Self {
        let delivery = Arc::new(delivery::ImageDelivery {
            jobs: lane.jobs.clone(),
            objects: lane.objects.clone(),
            reply_limit: release::REPLY_BODY_MAX,
        });
        Self {
            config,
            clock,
            lane,
            peers: Arc::new(peers::DaemonPeers(consumer)),
            delivery,
        }
    }

    pub(super) async fn invoke(
        &self,
        stamp: Option<&ScopeStamp>,
        args: Value,
        groups: Option<&[String]>,
        reply_mode: ReplyMode,
        cancelled: Cancel,
    ) -> Result<Vec<u8>, ErrorBody> {
        let mut log = CallLog::default();
        let started = Instant::now();
        let result = self
            .run(stamp, args, groups, reply_mode, &cancelled, &mut log)
            .await;
        let outcome = match &result {
            Ok(_) => "delivered",
            Err(err) => err.0.code.as_str(),
        };
        tracing::info!(agent_id = log.agent, count = log.count, format = log.format, decision_id = log.decision,
            job_ids = ?log.jobs, artifact_ids = ?log.artifacts, reply_mode = reply_mode.as_str(), outcome, elapsed_ms = started.elapsed().as_millis() as u64, "image tool call ended");
        result.map_err(|err| err.0)
    }

    async fn run(
        &self,
        stamp: Option<&ScopeStamp>,
        args: Value,
        groups: Option<&[String]>,
        reply_mode: ReplyMode,
        cancelled: &Cancel,
        log: &mut CallLog,
    ) -> Result<Vec<u8>, ImageError> {
        let subject = Subject::admit(stamp)?;
        log.agent.clone_from(&subject.agent);
        if subject.worker && reply_mode == ReplyMode::LegacyText {
            return Err(Code::MediaReplyRequired.into());
        }
        let args = Arguments::read(args)?;
        let format = args.format.map(arguments::Format::mime);
        log.count = args.count;
        log.format = format;
        let has_local = self
            .lane
            .bindings
            .read()
            .map_err(|_| Code::InternalError)?
            .iter()
            .any(|binding| binding.engine.kind == Kind::Image && binding.engine.local);
        let privacy = self
            .config
            .image_tool_privacy(has_local)
            .map_err(|_| Code::PrivacyLocalOnly)?;
        let local_only = privacy.media == MediaPrivacy::LocalOnly;
        let ask = self.config.image.approval == ImageApproval::Card;
        let Preflight {
            artifacts,
            routing,
            card,
        } = Preflight::run(self.peers.as_ref(), &subject, &args, ask, cancelled).await?;
        if let Some(card) = card {
            card.approve(cancelled).await?;
        }
        let deadline = Instant::now() + JOB_BUDGET;
        let work: Arc<dyn AdmissionWork> = self.lane.jobs.clone();
        let router = ScopedRoutingHandle::with_transport(
            routing,
            self.clock.clone(),
            Some(Arc::downgrade(&work)),
            self.config.renewal_retry_ms,
            groups.map(<[String]>::to_vec),
        );
        let decision = tokio::select! {
            biased;
            _ = cancelled.wait() => return Err(Code::TimedOut.into()),
            _ = sleep_until(deadline) => return Err(Code::TimedOut.into()),
            result = router.select(select_request(format, local_only)) => result.map_err(|err| PositionFailure::select(err, format.is_some()))?,
        };
        log.decision.clone_from(&decision.decision_id);
        let binding = find_binding(
            self.lane
                .bindings
                .read()
                .map_err(|_| Code::InternalError)?
                .as_slice(),
            &decision,
            local_only,
        )?;
        let size = args
            .aspect
            .size(binding.engine.sizes.as_deref().unwrap_or_default())
            .ok_or(Code::UnsupportedAspect)?;
        let mut input = ImageInput::new(args.prompt.clone()).with_size(size.to_owned());
        input.format = format.map(str::to_owned);
        let snapshot = jobs::run(
            self.lane.jobs.clone(),
            Arc::new(router),
            jobs::SubmitPlan {
                count: args.count,
                agent: subject.agent,
                project: subject.project,
                decision: decision.decision_id,
                binding,
                input,
                #[cfg(test)]
                pause_after_first_submit: self.lane.pause_after_first_submit.clone(),
            },
            deadline,
            cancelled,
        )
        .await?;
        log.jobs = snapshot.jobs.iter().map(|job| job.job_id.clone()).collect();
        let (positions, spend) = snapshot.positions(args.count);
        if cancelled.is_cancelled() {
            return Err(Code::TimedOut.into());
        }
        if let Some(failures) = positions
            .iter()
            .map(|pos| match pos {
                Position::Failed(failure) => Some(failure.clone()),
                Position::Done(_) => None,
            })
            .collect::<Option<Vec<_>>>()
        {
            return Err(ImageError::undelivered(&failures, spend));
        }
        let answer = match self
            .delivery
            .deliver(
                DeliveryInput {
                    prompt: args.prompt,
                    title: args.title,
                    positions,
                    artifacts,
                    reply_mode,
                },
                cancelled,
            )
            .await
        {
            Ok(delivered) => {
                log.artifacts = delivered.artifact_ids;
                Ok(delivered.reply)
            }
            Err(failures) => Err(ImageError::undelivered(&failures, spend)),
        };
        if cancelled.is_cancelled() {
            return Err(Code::TimedOut.into());
        }
        answer
    }
}

#[derive(Default)]
struct CallLog {
    agent: String,
    count: usize,
    format: Option<&'static str>,
    decision: String,
    jobs: Vec<String>,
    artifacts: Vec<String>,
}

fn select_request(format: Option<&str>, local_only: bool) -> SelectMediaRequest {
    let mut requirements = EngineRequirements::new();
    requirements.format = format.map(str::to_owned);
    SelectMediaRequest::new(
        "colliculus.image",
        cortexkit_role_routing::select_engine::Kind::Image,
        MediaRequirements::new(requirements),
        if local_only {
            Privacy::LocalOnly
        } else {
            Privacy::RemoteAllowed
        },
    )
}

fn find_binding(
    bindings: &[EngineBinding],
    decision: &SelectMediaAnswer,
    local_only: bool,
) -> Result<EngineBinding, Code> {
    let mut matches = bindings.iter().filter(|binding| {
        binding.engine.kind == Kind::Image && binding.engine.model == decision.engine.model
    });
    let binding = matches.next().ok_or(Code::InternalError)?;
    if matches.next().is_some()
        || binding.account_provider != decision.engine.provider
        || (local_only && !binding.engine.local)
    {
        return Err(Code::InternalError);
    }
    Ok(binding.clone())
}
