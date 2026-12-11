use async_trait::async_trait;
use colliculus_core::{
    clock::Clock,
    jobs::{
        EngineBinding, JobService, Jobs, ToolCall, ToolJobSnapshot, ToolSubmission, TOOL_PRINCIPAL,
    },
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
mod consent;
mod jobs;
mod outcome;
mod peers;
#[cfg(test)]
pub(super) mod tests;

use arguments::Arguments;
pub(super) use arguments::{catalog_tool, guide, manifest_tool, TAG};
use outcome::{Code, ImageError, PositionFailure, Spend};
use peers::{Peers, Preflight};

pub(super) const NAME: &str = "generate_image";
pub(super) const CAPABILITY: &str = "image.generate/v1";
const JOB_BUDGET: Duration = Duration::from_secs(120);
const POLL_TERMINAL: Duration = Duration::from_millis(100);

const _: () = assert!(!super::IMAGE_TOOLS_ENABLED || peers::ARTIFACT_CAPABILITY.is_some());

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
            worker,
        })
    }
}

pub(super) struct Lane {
    pub jobs: Arc<Jobs>,
    pub bindings: Arc<RwLock<Vec<EngineBinding>>>,
    #[cfg(test)]
    pub pause_after_first_submit: Option<Arc<tokio::sync::Notify>>,
}

pub(super) struct ImageTools {
    config: Config,
    clock: Arc<dyn Clock>,
    lane: Lane,
    peers: Arc<dyn Peers>,
    artifact_capability: Option<&'static str>,
    delivery: Option<Arc<dyn Delivery>>,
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

#[allow(dead_code, reason = "Inputs consumed by the artifact and reply stage")]
pub(super) struct DeliveryInput {
    pub prompt: String,
    pub title: Option<String>,
    pub positions: Vec<Position>,
    /// None for worker runs, which must not create artifacts.
    pub artifacts: Option<Arc<dyn PeerTransport>>,
}

pub(super) enum Position {
    Done(
        #[allow(dead_code, reason = "The artifact stage consumes the frozen job")] ToolJobSnapshot,
    ),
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
        Self {
            config,
            clock,
            lane,
            peers: Arc::new(peers::DaemonPeers(consumer)),
            artifact_capability: peers::ARTIFACT_CAPABILITY,
            delivery: None,
        }
    }

    pub(super) async fn invoke(
        &self,
        stamp: Option<&ScopeStamp>,
        args: Value,
        groups: Option<&[String]>,
        cancelled: Cancel,
    ) -> Result<Vec<u8>, ErrorBody> {
        let mut log = CallLog::default();
        let started = Instant::now();
        let result = self.run(stamp, args, groups, &cancelled, &mut log).await;
        let outcome = match &result {
            Ok(_) => "delivered",
            Err(err) => err.0.code.as_str(),
        };
        tracing::info!(agent_id = log.agent, count = log.count, format = log.format, decision_id = log.decision,
            job_ids = ?log.jobs, artifact_ids = ?log.artifacts, outcome, elapsed_ms = started.elapsed().as_millis() as u64, "image tool call ended");
        result.map_err(|err| err.0)
    }

    async fn run(
        &self,
        stamp: Option<&ScopeStamp>,
        args: Value,
        groups: Option<&[String]>,
        cancelled: &Cancel,
        log: &mut CallLog,
    ) -> Result<Vec<u8>, ImageError> {
        let subject = Subject::admit(stamp)?;
        log.agent.clone_from(&subject.agent);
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
        let delivery = self.delivery.as_ref().ok_or(Code::ArtifactUnavailable)?;
        let Preflight {
            artifacts,
            routing,
            card,
        } = Preflight::run(
            self.peers.as_ref(),
            self.artifact_capability,
            &subject,
            &args,
            ask,
            cancelled,
        )
        .await?;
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
        let mut input = ImageInput::new(args.prompt.clone(), size.to_owned());
        input.format = format.map(str::to_owned);
        let snapshot = jobs::run(
            self.lane.jobs.clone(),
            Arc::new(router),
            jobs::SubmitPlan {
                count: args.count,
                agent: subject.agent,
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
        match delivery
            .deliver(
                DeliveryInput {
                    prompt: args.prompt,
                    title: args.title,
                    positions,
                    artifacts,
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
        }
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
