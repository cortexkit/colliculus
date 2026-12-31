use crate::{
    catalog::{CatalogEntry, CatalogError, CatalogService, CatalogValue},
    peers::PeerError,
    service::routing_transport::{CapabilityReply, CapabilityTransport, OptionalParams},
};
use async_trait::async_trait;
use colliculus_core::{
    budget::{
        unpriced_capability, Attribution, BatchEstimator, Budget, CatalogStatus, Hold,
        LimitVerdict, OwnedId, Owner, ReleaseUse, Unanswered, BOUND, MEDIA_BOUND, WARM_BOUND,
    },
    usage::{UsageReaderPresence, SPENDING_TRACKER},
};
use colliculus_engines::rows::{
    compiled_rows, price_selectors,
    reservation::{
        image_tokens, GEMINI_TRANSCRIBE_TOKENS_PER_SECOND, GEMINI_TTS_CHARS_PER_SECOND,
        GEMINI_TTS_CHARS_PER_TOKEN, GEMINI_TTS_OUTPUT_TOKENS_PER_SECOND,
    },
    EngineRow,
};
use cortexkit_causes::Causes;
use cortexkit_role_budget::{
    ReleaseReply, ReleaseRequest, UnpricedVerdictRequest, Verdict, VerdictReply, VerdictRequest,
    WithdrawReply, WithdrawRequest, BUDGET_RELEASE_UNUSED_CAPABILITY, CONTRACT,
    LIMITS_KNOWN_CAPABILITY, LIMITS_KNOWN_CONSUMER, MEDIA_OUTPUT_FACTS_CAPABILITY, RELEASE,
    SPENDING_UNSETTLED_CONSUMER, VERDICT, WITHDRAW,
};
use cortexkit_role_media::{
    describe::{Engine, Kind},
    errors::Refusal,
    jobs::{JobInput, SubmitRequest},
};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, LazyLock},
};
use subc_client_rs::{
    consumer::ReverseRequestRegistry, CallOptions, CatalogEntry as ModuleEntry, CatalogState,
    SubcConsumer,
};
use subc_protocol::{scope::ScopeStamp, BindIdentity};

const INPUT_AUDIO_SECONDS: &str = "rate.input_audio.per_second";
const INPUT_VIDEO_SECONDS: &str = "rate.input_video.per_second";
const INPUT_AUDIO: &str = "rate.input_audio";
const INPUT_TEXT: &str = "rate.input";
const OUTPUT_AUDIO: &str = "rate.output_audio";
const OUTPUT_IMAGE: &str = "rate.output_image";
const OUTPUT_TEXT: &str = "rate.output";
/// Google's image models also bill the text they write while planning a picture.
/// Real jobs used 777 and 845 tokens; the maximum allows twice this estimate.
const GEMINI_IMAGE_TEXT_TOKENS: u64 = 1_000;
// Around 10 characters per second is slow speech; rounding up at that speed
// gives a conservative hold for output seconds before the audio exists.
const SLOW_SPEECH_CHARS_PER_SECOND: u64 = 10;

struct SpendingTracker {
    transport: Arc<CapabilityTransport>,
    /// Strict media calls and withdrawals have their own route.
    media: Option<Arc<CapabilityTransport>>,
    presence: Arc<dyn UsageReaderPresence>,
    consumer: Option<Arc<SubcConsumer>>,
}

pub fn with_consumer(
    consumer: Arc<SubcConsumer>,
    mut options: CallOptions,
    presence: Arc<dyn UsageReaderPresence>,
) -> Budget {
    options.timeout = BOUND;
    options.route_retry_deadline = BOUND;
    let connect = |mut options: CallOptions, route| {
        // CallOptions clones share their declarations. These capabilities are
        // for verdicts, not for routes to other modules.
        options.reverse_requests = ReverseRequestRegistry::new();
        let options = options
            .with_consumer_capability(LIMITS_KNOWN_CONSUMER)
            .and_then(|options| options.with_consumer_capability(SPENDING_UNSETTLED_CONSUMER))
            .expect("a constant and valid capability name");
        Arc::new(CapabilityTransport::with_consumer(
            consumer.clone(),
            CONTRACT,
            BindIdentity::new("colliculus", route),
            options,
        ))
    };
    let mut media_options = options.clone();
    media_options.timeout = MEDIA_BOUND;
    media_options.route_retry_deadline = MEDIA_BOUND;
    Budget::new(Arc::new(SpendingTracker {
        transport: connect(options, "peers"),
        media: Some(connect(media_options, "budget-media")),
        presence,
        consumer: Some(consumer),
    }))
}

#[cfg(all(test, feature = "test-fakes"))]
fn over(transport: CapabilityTransport) -> Budget {
    let transport = Arc::new(transport);
    Budget::new(Arc::new(SpendingTracker {
        transport: transport.clone(),
        media: Some(transport),
        presence: Arc::new(crate::context::UsageReaderCatalog(Arc::new(
            crate::peers::fake::RecordingContextInputs::new(),
        ))),
        consumer: None,
    }))
}

fn declares(module: &ModuleEntry, capability: &str) -> bool {
    module
        .capabilities
        .as_ref()
        .is_some_and(|caps| caps.provides.iter().any(|name| name == capability))
}

fn catalog_status(entries: &[ModuleEntry], complete: Option<bool>) -> CatalogStatus {
    let enabled = || {
        entries
            .iter()
            .filter(|module| module.configured_enabled != Some(false))
    };
    let has_provider = enabled().any(|module| declares(module, LIMITS_KNOWN_CAPABILITY));
    // A starting module may still declare that it keeps limits. A stopped or
    // failed module with no declarations must not delay unrelated spending.
    let undeclared = enabled().any(|module| {
        module.capabilities.is_none()
            && matches!(
                module.state,
                Some(CatalogState::Starting | CatalogState::Restarting)
            )
    });
    let complete = if undeclared { Some(false) } else { complete };
    CatalogStatus {
        has_provider,
        complete,
        running: enabled().any(|module| {
            module.is_running() && module.nonce_verified && declares(module, CONTRACT)
        }),
        no_enabled_owner: complete == Some(true)
            && !enabled()
                .any(|module| declares(module, CONTRACT) || module.module_id == SPENDING_TRACKER),
    }
}

#[async_trait]
impl Owner for SpendingTracker {
    async fn installed(&self) -> Result<bool, Unanswered> {
        if let Some(consumer) = &self.consumer {
            let snapshot = consumer
                .catalog_snapshot(None)
                .await
                .map_err(|_| Unanswered::Unavailable)?;
            let mut owners = snapshot.modules.iter().filter(|module| {
                declares(module, CONTRACT) || module.module_id == SPENDING_TRACKER
            });
            if let Some(first) = owners.next() {
                return if std::iter::once(first)
                    .chain(owners)
                    .any(|module| module.configured_enabled != Some(false))
                {
                    Ok(true)
                } else {
                    Err(Unanswered::Disabled)
                };
            }
            match catalog_status(&snapshot.modules, snapshot.catalog_complete).complete {
                Some(true) => return Ok(false),
                Some(false) => return Err(Unanswered::Unavailable),
                None => {} // A legacy service may list a stopped owner only in the supervisor.
            }
        } else if matches!(self.transport.installed().await, Ok(true)) {
            return Ok(true);
        }
        self.presence
            .is_installed(SPENDING_TRACKER)
            .await
            .ok_or(Unanswered::Unavailable)
    }

    async fn limits_catalog(&self) -> Option<CatalogStatus> {
        match &self.consumer {
            Some(consumer) => {
                let snapshot = consumer.catalog_snapshot(None).await.ok()?;
                Some(catalog_status(&snapshot.modules, snapshot.catalog_complete))
            }
            #[cfg(all(test, feature = "test-fakes"))]
            None => Some(CatalogStatus {
                has_provider: self.transport.lists(LIMITS_KNOWN_CAPABILITY).await,
                complete: Some(true),
                running: self.transport.lists(CONTRACT).await,
                no_enabled_owner: false,
            }),
            #[cfg(not(all(test, feature = "test-fakes")))]
            None => None,
        }
    }

    fn catalog_changed(&self) {
        self.transport.rediscover();
        if let Some(media) = &self.media {
            media.rediscover();
        }
    }

    async fn warm(&self) {
        self.transport.warm(WARM_BOUND).await;
    }

    async fn verdict(
        &self,
        request: VerdictRequest,
        hold: Option<&Hold>,
    ) -> Result<LimitVerdict<Verdict>, Unanswered> {
        self.verdict_for(request, hold, None).await
    }

    async fn verdict_for(
        &self,
        mut request: VerdictRequest,
        hold: Option<&Hold>,
        expected_owner: Option<&str>,
    ) -> Result<LimitVerdict<Verdict>, Unanswered> {
        request.hold_id = hold.map(|hold| hold.id.clone());
        let params = serde_json::to_value(request).map_err(|_| Unanswered::Unreadable)?;
        decode_limits(
            self.transport
                .call_resolved(
                    VERDICT,
                    params,
                    None,
                    hold.map(|hold| hold.owner.as_str()).or(expected_owner),
                )
                .await,
        )
    }

    async fn unpriced_verdict(
        &self,
        mut request: UnpricedVerdictRequest,
        hold: Option<&Hold>,
        expected_owner: Option<&str>,
    ) -> Result<LimitVerdict<Verdict>, Unanswered> {
        let capability = unpriced_capability(hold);
        request.hold_id = hold.map(|hold| hold.id.clone());
        let params = serde_json::to_value(request).map_err(|_| Unanswered::Unreadable)?;
        let reply = self
            .transport
            .call_resolved(
                VERDICT,
                params,
                Some(capability),
                hold.map(|hold| hold.owner.as_str()).or(expected_owner),
            )
            .await;
        if matches!(reply, Ok(CapabilityReply::Unsupported)) {
            return Err(Unanswered::Unsupported(capability));
        }
        decode_limits(reply)
    }

    async fn media_verdict(
        &self,
        request: VerdictRequest,
        expected_owner: Option<&str>,
    ) -> Result<LimitVerdict<VerdictReply>, Unanswered> {
        let transport = self.media.as_ref().ok_or(Unanswered::Unavailable)?;
        let params = serde_json::to_value(request).map_err(|_| Unanswered::Unreadable)?;
        let reply = transport
            .call_resolved_with_optional(
                VERDICT,
                params,
                Some(cortexkit_role_budget::BUDGET_MEDIA_CAPABILITY),
                expected_owner,
                Some(OptionalParams {
                    capability: MEDIA_OUTPUT_FACTS_CAPABILITY,
                    omit: |params| {
                        if let Some(media) = params
                            .get_mut("media")
                            .and_then(serde_json::Value::as_object_mut)
                        {
                            media.remove("output_facts");
                        }
                    },
                }),
            )
            .await;
        decode_with_limits(
            reply,
            cortexkit_role_budget::decode_verdict_reply_with_approval,
        )
    }

    async fn release(&self, hold: &Hold, usage: ReleaseUse) -> Result<ReleaseReply, Unanswered> {
        let mut request = ReleaseRequest::new(&hold.id);
        let optional = (usage == ReleaseUse::NothingSent).then_some(OptionalParams {
            capability: BUDGET_RELEASE_UNUSED_CAPABILITY,
            omit: |params| {
                if let Some(fields) = params.as_object_mut() {
                    fields.remove("nothing_sent");
                }
            },
        });
        if optional.is_some() {
            request = request.with_nothing_sent();
        }
        let reply = self
            .transport
            .call_resolved_with_optional(RELEASE, json!(request), None, Some(&hold.owner), optional)
            .await;
        let (body, _) = resolved_answer(reply)?;
        cortexkit_role_budget::decode_release_reply(&body).map_err(unreadable)
    }

    async fn withdraw(&self, approval: &OwnedId) -> Result<WithdrawReply, Unanswered> {
        let transport = self.media.as_ref().ok_or(Unanswered::Unavailable)?;
        let request = WithdrawRequest::new(&approval.id);
        let reply = transport
            .call_resolved(
                WITHDRAW,
                serde_json::json!(request),
                Some(cortexkit_role_budget::BUDGET_CARD_WAIT_CAPABILITY),
                Some(&approval.owner),
            )
            .await;
        let (body, _) = resolved_answer(reply)?;
        cortexkit_role_budget::decode_withdraw_reply(&body).map_err(unreadable)
    }
}

#[cfg(all(test, feature = "test-fakes"))]
pub(crate) fn decode_verdict(reply: Result<Vec<u8>, PeerError>) -> Result<Verdict, Unanswered> {
    decode_reply(reply, cortexkit_role_budget::decode_verdict_reply)
}

fn decode_limits(
    reply: Result<CapabilityReply, PeerError>,
) -> Result<LimitVerdict<Verdict>, Unanswered> {
    decode_with_limits(reply, cortexkit_role_budget::decode_verdict_reply)
}

fn decode_with_limits<T>(
    reply: Result<CapabilityReply, PeerError>,
    decode: impl FnOnce(&[u8]) -> Result<T, cortexkit_role_budget::ReplyDecodeError>,
) -> Result<LimitVerdict<T>, Unanswered> {
    let (body, provider) = resolved_answer(reply)?;
    let word = provider
        .limits_known
        .then(|| {
            cortexkit_role_budget::decode_verdict_reply_with_limits(&body).map(|(_, limits)| limits)
        })
        .transpose()
        .map_err(unreadable)?;
    Ok(LimitVerdict {
        reply: decode(&body).map_err(unreadable)?,
        owner: provider.id,
        word,
    })
}

fn resolved_answer(
    reply: Result<CapabilityReply, PeerError>,
) -> Result<(Vec<u8>, crate::service::routing_transport::ResolvedProvider), Unanswered> {
    match reply.map_err(unanswered)? {
        CapabilityReply::Answer(body, provider) => Ok((body, provider)),
        CapabilityReply::OtherOwner => Err(Unanswered::OtherOwner),
        CapabilityReply::Unsupported => Err(Unanswered::Unavailable),
    }
}

#[cfg(all(test, feature = "test-fakes"))]
pub(crate) fn decode_media_verdict(
    reply: Result<Vec<u8>, PeerError>,
) -> Result<VerdictReply, Unanswered> {
    decode_reply(
        reply,
        cortexkit_role_budget::decode_verdict_reply_with_approval,
    )
}

#[cfg(all(test, feature = "test-fakes"))]
fn decode_reply<T>(
    reply: Result<Vec<u8>, PeerError>,
    decode: impl FnOnce(&[u8]) -> Result<T, cortexkit_role_budget::ReplyDecodeError>,
) -> Result<T, Unanswered> {
    decode(&reply.map_err(unanswered)?).map_err(unreadable)
}

fn unanswered(error: PeerError) -> Unanswered {
    match error {
        PeerError::Refused(body) => refused(
            body.get("code")
                .and_then(Value::as_str)
                .unwrap_or("refused")
                .to_owned(),
            body.get("detail"),
        ),
        PeerError::InvalidReply => Unanswered::Unreadable,
        PeerError::Unavailable => Unanswered::Unavailable,
    }
}

fn refused(code: String, detail: Option<&Value>) -> Unanswered {
    Unanswered::Refused {
        code,
        causes: detail
            .and_then(Causes::from_detail)
            .map(|causes| json!(causes)),
    }
}

fn unreadable(error: cortexkit_role_budget::ReplyDecodeError) -> Unanswered {
    match error {
        cortexkit_role_budget::ReplyDecodeError::Refused { code, detail, .. } => {
            refused(code, detail.as_ref())
        }
        _ => Unanswered::Unreadable,
    }
}

pub fn attribution(scope: Option<&ScopeStamp>) -> Attribution {
    scope.map_or_else(Attribution::default, |scope| Attribution {
        agent_id: scope
            .attributes
            .on_behalf_of_agent
            .clone()
            .or_else(|| scope.attributes.agent_id.clone()),
        project_id: scope.project_id.clone(),
        caller: None,
    })
}

fn estimate(entry: &CatalogEntry, key: &str, quantity: u64, denominator: u64) -> Option<u64> {
    if entry
        .price_states
        .get(key)
        .is_some_and(|state| state == "stated_zero")
    {
        return Some(0);
    }
    Some(entry.pricing.usd.get(key)?.estimate(quantity, denominator))
}

fn rate_key_matches(key: &str, base: &str, selectors: &BTreeMap<String, String>) -> bool {
    if key == base {
        return selectors.is_empty();
    }
    let Some(suffix) = key
        .strip_prefix(base)
        .and_then(|tail| tail.strip_prefix('.'))
    else {
        return false;
    };
    let mut parts = suffix.split('.');
    let mut seen = BTreeSet::new();
    while let Some(name) = parts.next() {
        let Some(value) = parts.next() else {
            return false;
        };
        if name.is_empty()
            || value.is_empty()
            || !seen.insert(name)
            || selectors.get(name).is_none_or(|selected| selected != value)
        {
            return false;
        }
    }
    seen.len() == selectors.len()
}

fn estimate_unit<'a>(
    entry: &'a CatalogEntry,
    base: &str,
    selectors: &BTreeMap<String, String>,
    quantity: u64,
    denominator: u64,
) -> Option<RateEstimate<'a>> {
    entry
        .pricing
        .usd
        .keys()
        .chain(entry.price_states.keys())
        .filter(|key| rate_key_matches(key, base, selectors))
        .find_map(|key| estimate_rate(entry, key, quantity, denominator))
}

fn add(left: Option<u64>, right: Option<u64>) -> Option<u64> {
    Some(
        left?
            .saturating_add(right?)
            .min(cortexkit_role_budget::MAX_NANOS),
    )
}

pub(crate) fn engine_row(kind: &Kind, provider: &str, model: &str) -> Option<&'static EngineRow> {
    static ROWS: LazyLock<Vec<EngineRow>> =
        LazyLock::new(|| compiled_rows().expect("compiled engine rows must parse"));
    ROWS.iter().find(|row| {
        &row.engine.kind == kind && row.engine.provider == provider && row.engine.model == model
    })
}

/// The price variant of a job. Names that go along can make it dearer; if privacy
/// strips them before it is sent, having held the higher price is safe.
pub(crate) fn job_price_selectors(engine: &Engine, input: &JobInput) -> BTreeMap<String, String> {
    let terms = match input {
        JobInput::Transcribe(input) => input.bias.as_ref().map(|bias| bias.terms.as_slice()),
        _ => None,
    }
    .unwrap_or_default();
    engine_row(&engine.kind, &engine.provider, &engine.model).map_or_else(BTreeMap::new, |row| {
        price_selectors(row.family, input, terms)
    })
}

fn estimate_job(
    entry: &CatalogEntry,
    engine: &Engine,
    request: &SubmitRequest,
    ms: Option<u64>,
) -> Option<u64> {
    let selectors = job_price_selectors(engine, &request.input);
    estimate_job_with_selectors(entry, engine, request, ms, &selectors)
}

pub(crate) fn estimate_job_with_selectors(
    entry: &CatalogEntry,
    engine: &Engine,
    request: &SubmitRequest,
    ms: Option<u64>,
    selectors: &BTreeMap<String, String>,
) -> Option<u64> {
    Some(job_estimate_with_selectors(entry, engine, &request.input, ms, selectors)?.cost_nanos())
}

pub(crate) struct RateEstimate<'a> {
    pub(crate) key: &'a str,
    pub(crate) quantity: u64,
    pub(crate) denominator: u64,
    cost_nanos: u64,
}

fn estimate_rate<'a>(
    entry: &CatalogEntry,
    key: &'a str,
    quantity: u64,
    denominator: u64,
) -> Option<RateEstimate<'a>> {
    Some(RateEstimate {
        key,
        quantity,
        denominator,
        cost_nanos: estimate(entry, key, quantity, denominator)?,
    })
}

pub(crate) struct JobEstimate<'a> {
    first: RateEstimate<'a>,
    second: Option<RateEstimate<'a>>,
    pub(crate) output_priced: bool,
    /// What the job may cost beyond its estimate because one part of the output,
    /// unlike the rest, has no fixed size.
    pub(crate) headroom_nanos: u64,
}

impl<'a> JobEstimate<'a> {
    fn fixed(first: RateEstimate<'a>) -> Self {
        Self {
            first,
            second: None,
            output_priced: false,
            headroom_nanos: 0,
        }
    }

    pub(crate) fn cost_nanos(&self) -> u64 {
        let second = self.second.as_ref().map_or(0, |rate| rate.cost_nanos);
        (self.first.cost_nanos + second).min(cortexkit_role_budget::MAX_NANOS)
    }

    pub(crate) fn rates(&self) -> impl Iterator<Item = &RateEstimate<'a>> {
        std::iter::once(&self.first).chain(self.second.iter())
    }
}

pub(crate) fn job_estimate_with_selectors<'a>(
    entry: &'a CatalogEntry,
    engine: &Engine,
    input: &JobInput,
    ms: Option<u64>,
    selectors: &BTreeMap<String, String>,
) -> Option<JobEstimate<'a>> {
    let rate = match input {
        JobInput::Transcribe(_) => {
            let ms = ms?;
            estimate_unit(entry, INPUT_AUDIO_SECONDS, selectors, ms, 1000).or_else(|| {
                estimate_rate(
                    entry,
                    INPUT_AUDIO,
                    ms.saturating_mul(GEMINI_TRANSCRIBE_TOKENS_PER_SECOND),
                    1000,
                )
            })
        }
        JobInput::Synthesize(input) => {
            let chars = input.text.chars().count() as u64;
            let fixed = estimate_unit(
                entry,
                "rate.input.per_utf8_byte",
                selectors,
                input.text.len() as u64,
                1,
            )
            .or_else(|| {
                estimate_unit(
                    entry,
                    "rate.input.per_utf16_unit",
                    selectors,
                    input.text.encode_utf16().count() as u64,
                    1,
                )
            })
            .or_else(|| estimate_unit(entry, "rate.input.per_character", selectors, chars, 1));
            if let Some(rate) = fixed {
                return Some(JobEstimate::fixed(rate));
            }
            if let Some(rate) = estimate_unit(
                entry,
                "rate.output_audio.per_second",
                selectors,
                chars.div_ceil(SLOW_SPEECH_CHARS_PER_SECOND),
                1,
            ) {
                return Some(JobEstimate {
                    first: rate,
                    second: None,
                    output_priced: true,
                    headroom_nanos: 0,
                });
            }
            return Some(JobEstimate {
                first: estimate_rate(entry, INPUT_TEXT, chars, GEMINI_TTS_CHARS_PER_TOKEN)?,
                second: Some(estimate_rate(
                    entry,
                    OUTPUT_AUDIO,
                    chars.saturating_mul(GEMINI_TTS_OUTPUT_TOKENS_PER_SECOND),
                    GEMINI_TTS_CHARS_PER_SECOND,
                )?),
                output_priced: true,
                headroom_nanos: 0,
            });
        }
        JobInput::Image(input) => {
            // A batch is submitted as separate jobs, charged one image at a time.
            if let Some(rate) = estimate_unit(entry, "rate.output_image.per_image", selectors, 1, 1)
            {
                return Some(JobEstimate::fixed(rate));
            }
            let tokens = image_tokens(
                &engine.provider,
                &engine.model,
                input.aspect_ratio.as_deref().or(input.size.as_deref())?,
                input.resolution.as_deref().or(input.quality.as_deref()),
            )?;
            let text = (engine.provider == "google")
                .then(|| estimate_rate(entry, OUTPUT_TEXT, GEMINI_IMAGE_TEXT_TOKENS, 1))
                .flatten();
            return Some(JobEstimate {
                first: estimate_rate(entry, OUTPUT_IMAGE, tokens, 1)?,
                output_priced: false,
                headroom_nanos: text.as_ref().map_or(0, |rate| rate.cost_nanos),
                second: text,
            });
        }
        JobInput::Video(input) => estimate_unit(
            entry,
            "rate.output_video.per_second",
            selectors,
            input.duration_s,
            1,
        )
        .or_else(|| estimate_unit(entry, "rate.output_video.per_video", selectors, 1, 1))
        .or_else(|| {
            let per_second = entry
                .pricing
                .video_tokens_per_second
                .get(input.resolution.as_deref().unwrap_or("720p"))?;
            estimate_rate(
                entry,
                "rate.output_video",
                input.duration_s.saturating_mul(*per_second),
                1,
            )
        }),
        _ => None,
    }?;
    Some(JobEstimate::fixed(rate))
}

impl BatchEstimator for CatalogService {
    fn estimate(
        &self,
        engine: &Engine,
        request: &SubmitRequest,
        ms: Option<u64>,
    ) -> Result<Option<u64>, Refusal> {
        let record = match self.record(&engine.provider, &engine.model) {
            Ok(record) => record,
            Err(CatalogError::StoreUnavailable) => None,
            Err(error) => return Err(crate::catalog::unavailable(error.reason())),
        };
        Ok(record.and_then(|record| match record.value {
            CatalogValue::Entry(entry) => estimate_job(&entry, engine, request, ms),
            CatalogValue::Tombstone => None,
        }))
    }
}

// Each of these is `None` when a rate it needs isn't known.

pub fn dictation_minute(entry: &CatalogEntry) -> Option<u64> {
    estimate(entry, INPUT_AUDIO_SECONDS, 60, 1)
}

/// One minute of a Live 1 call with the camera on.
pub fn live_minute(entry: &CatalogEntry) -> Option<u64> {
    use colliculus_engines::gemini_live::live_minute as tokens;

    [
        (INPUT_TEXT, tokens::INPUT),
        (INPUT_AUDIO, tokens::INPUT_AUDIO),
        ("rate.input_video", tokens::INPUT_VIDEO),
        (OUTPUT_AUDIO, tokens::OUTPUT_AUDIO),
        // Google bills thought tokens at the text output rate.
        ("rate.output", tokens::OUTPUT + tokens::REASONING),
    ]
    .into_iter()
    .try_fold(0, |total, (rate, quantity)| {
        add(Some(total), estimate(entry, rate, quantity, 1))
    })
}

/// One minute of a Duplex call with the camera on. Google bills its sound and
/// picture by the second and adds text and thought tokens. `None` unless every
/// one of these rates is known: this model isn't offered without them.
pub fn duplex_minute(entry: &CatalogEntry) -> Option<u64> {
    use colliculus_engines::gemini_live::duplex_minute as minute;

    [
        (INPUT_AUDIO_SECONDS, minute::SECONDS),
        (INPUT_VIDEO_SECONDS, minute::SECONDS),
        (INPUT_TEXT, minute::INPUT),
        ("rate.output", minute::OUTPUT),
        ("rate.reasoning", minute::REASONING),
    ]
    .into_iter()
    .try_fold(0, |total, (rate, quantity)| {
        add(Some(total), estimate(entry, rate, quantity, 1))
    })
}

/// One minute of a GPT-Live call. OpenAI bills these calls by duration, and
/// the camera may be on for the whole minute, so the camera's per-second rate
/// is added whenever the catalog prices it.
pub fn gpt_live_minute(entry: &CatalogEntry) -> Option<u64> {
    add(
        estimate(entry, INPUT_AUDIO_SECONDS, 60, 1),
        Some(estimate(entry, INPUT_VIDEO_SECONDS, 60, 1).unwrap_or(0)),
    )
}

#[cfg(all(test, feature = "test-fakes"))]
pub(crate) mod tests;
