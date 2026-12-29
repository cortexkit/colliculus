//! Compiled engine inventory. Protocol shapes stay in the family adapters.

pub mod reservation;

use crate::{
    assemblyai::AssemblyAi,
    bfl::Bfl,
    bria::Bria,
    deepgram::Deepgram,
    direct_video::DirectVideo,
    elevenlabs::Elevenlabs,
    engine::{visual::invalid_request, CancelSlot, Engine, EngineReport, EngineRequest},
    fal::Fal,
    fish_audio::FishAudio,
    gemini::Gemini,
    gemini_interactions::GeminiInteractions,
    ideogram::Ideogram,
    inworld::Inworld,
    murf::Murf,
    openai::OpenAi,
    recraft::Recraft,
    replicate::Replicate,
    revai::RevAi,
    rime::Rime,
    speechmatics::Speechmatics,
};
use async_trait::async_trait;
use cortexkit_role_media::{
    bias::BiasTerm,
    describe::{mime_matches, Engine as Fact, Kind},
    errors::Refusal,
    jobs::JobInput,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

// Require text and audio input and output prices for eligibility. Camera and
// cache prices are optional, and the 17 December Fusiform read bills reasoning as output.
pub const GEMINI_LIVE_ROWS: &str = include_str!("rows/gemini_live.json");
// Calls need both the audio and the camera price, so a call is refused as
// unpriced until the catalog prices the camera.
pub const OPENAI_LIVE_ROWS: &str = include_str!("rows/openai_live.json");

pub const COMPILED_ROWS: [&str; 22] = [
    include_str!("rows/openai.json"),
    include_str!("rows/gemini.json"),
    include_str!("rows/elevenlabs.json"),
    include_str!("rows/gemini_interactions.json"),
    include_str!("rows/fal.json"),
    include_str!("rows/replicate.json"),
    include_str!("rows/speechmatics.json"),
    include_str!("rows/revai.json"),
    crate::deepgram::ROWS,
    include_str!("rows/assemblyai.json"),
    include_str!("rows/rime.json"),
    include_str!("rows/murf.json"),
    include_str!("rows/fish_audio.json"),
    include_str!("rows/inworld.json"),
    include_str!("rows/bfl.json"),
    include_str!("rows/recraft.json"),
    // The daemon limits the manifest's role declarations to 16 KiB. Advertise
    // Ideogram's named presets and a few exact sizes, not every valid pixel pair.
    include_str!("rows/ideogram.json"),
    include_str!("rows/bria.json"),
    include_str!("rows/runway.json"),
    include_str!("rows/ltx.json"),
    GEMINI_LIVE_ROWS,
    OPENAI_LIVE_ROWS,
];
pub type EngineKey = (Kind, String, String);

/// The catalog can replace static bases without changing request construction.
pub trait EngineBases: Send + Sync {
    fn base(&self, kind: &Kind, provider: &str, model: &str) -> Option<String>;
}

impl EngineBases for BTreeMap<EngineKey, String> {
    fn base(&self, kind: &Kind, provider: &str, model: &str) -> Option<String> {
        self.get(&(kind.clone(), provider.into(), model.into()))
            .cloned()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Family {
    Openai,
    Gemini,
    Elevenlabs,
    GeminiInteractions,
    GeminiLive,
    OpenaiLive,
    Fal,
    Replicate,
    Speechmatics,
    Revai,
    Deepgram,
    Assemblyai,
    Rime,
    Murf,
    FishAudio,
    Inworld,
    Bfl,
    Recraft,
    Ideogram,
    Bria,
    Runway,
    Ltx,
}

/// Select the catalog price variant for a family's request. The caller supplies
/// the name-list terms separately because adapters receive them after privacy
/// filtering, rather than in the job input.
pub fn price_selectors(
    family: Family,
    input: &JobInput,
    terms: &[BiasTerm],
) -> BTreeMap<String, String> {
    let on_off = |enabled| if enabled { "on" } else { "off" };
    let (name, value) = match (family, input) {
        (Family::Deepgram, JobInput::Transcribe(input)) => (
            "multilingual",
            on_off(
                input
                    .language
                    .as_deref()
                    .and_then(|hint| crate::deepgram::language_code(hint).ok())
                    == Some("multi"),
            )
            .into(),
        ),
        (Family::Assemblyai, JobInput::Transcribe(_)) => {
            ("keyterms", on_off(!terms.is_empty()).into())
        }
        (Family::Fal, JobInput::Image(input)) => (
            "resolution",
            crate::fal::flux_resolution(input).replace('.', "_"),
        ),
        (Family::Fal, JobInput::Video(input)) => {
            ("audio", on_off(input.audio.unwrap_or(false)).into())
        }
        (Family::Replicate, JobInput::Video(input)) => {
            ("resolution", crate::replicate::wan_resolution(input).into())
        }
        // These input text rates do not vary by voice or output format.
        (Family::FishAudio | Family::Inworld, JobInput::Synthesize(_)) => return BTreeMap::new(),
        (Family::Bfl, JobInput::Image(input)) => {
            return crate::bfl::priced_variant(input).map_or_else(
                |_| BTreeMap::new(),
                |variant| {
                    [
                        ("resolution".into(), variant.band.into()),
                        ("quality".into(), variant.mode.into()),
                    ]
                    .into()
                },
            );
        }
        (Family::Ideogram, JobInput::Image(input)) => {
            return crate::ideogram::sizing(input).map_or_else(
                |_| BTreeMap::new(),
                |(_, quality, band)| {
                    [
                        ("resolution".into(), band.into()),
                        ("quality".into(), quality.into()),
                    ]
                    .into()
                },
            );
        }
        // Recraft has a single per-image rate, without selectors.
        (Family::Recraft, JobInput::Image(_)) => return BTreeMap::new(),
        (Family::Bria, JobInput::Image(_)) => return BTreeMap::new(),
        (Family::Ltx, JobInput::Video(input)) => {
            let Ok(resolution) = crate::direct_video::ltx_resolution(input) else {
                return BTreeMap::new();
            };
            ("resolution", resolution.into())
        }
        (Family::Runway, JobInput::Video(_)) => return BTreeMap::new(),
        _ => return BTreeMap::new(),
    };
    [(name.into(), value)].into()
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FamilyKnobs {
    pub thinking_level: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub opaque_image_background: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineRow {
    #[serde(flatten)]
    pub engine: Fact,
    pub family: Family,
    pub path: String,
    pub rate_keys: Vec<String>,
    /// The shortest clip a video model makes, if that is more than a second.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_duration_s: Option<u64>,
    /// The only clip lengths of a video model that doesn't make every length
    /// between its shortest and its longest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub durations_s: Option<Vec<u64>>,
    /// An exact count required by the adapter, not part of the wire declaration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub video_reference_count: Option<usize>,
    #[serde(default)]
    pub knobs: FamilyKnobs,
}

impl EngineRow {
    pub fn key(&self) -> EngineKey {
        (
            self.engine.kind.clone(),
            self.engine.provider.clone(),
            self.engine.model.clone(),
        )
    }

    /// The clip lengths in seconds that a video model makes, if its row says how
    /// long a clip can be.
    pub fn clip_seconds(&self) -> Option<Vec<u64>> {
        if self.engine.kind != Kind::Video {
            return None;
        }
        let longest = self.engine.max_duration_ms? / 1_000;
        Some(match &self.durations_s {
            Some(lengths) => lengths.clone(),
            None => (self.min_duration_s.unwrap_or(1)..=longest).collect(),
        })
    }

    pub fn adapter(&self, timeout: Duration) -> Arc<dyn Engine> {
        Arc::new(Dispatched {
            formats: self.engine.formats.clone(),
            reference_formats: self.engine.reference_formats.clone().unwrap_or_default(),
            clip_seconds: self.clip_seconds(),
            adapter: self.family_adapter(timeout),
        })
    }

    fn family_adapter(&self, timeout: Duration) -> Arc<dyn Engine> {
        match self.family {
            Family::Openai => Arc::new(OpenAi::new().with_timeout(timeout)),
            Family::Gemini => Arc::new(
                Gemini::new()
                    .with_thinking_level(self.knobs.thinking_level.clone())
                    .with_opaque_image_background(self.knobs.opaque_image_background)
                    .with_timeout(timeout),
            ),
            Family::Elevenlabs => Arc::new(Elevenlabs::new().with_timeout(timeout)),
            Family::GeminiInteractions => Arc::new(GeminiInteractions::new().with_timeout(timeout)),
            Family::GeminiLive | Family::OpenaiLive => Arc::new(crate::engine::StubEngine),
            Family::Fal => Arc::new(
                Fal::new()
                    .with_start_image(self.video_reference_count == Some(1))
                    .with_timeout(timeout),
            ),
            Family::Replicate => Arc::new(Replicate::new().with_timeout(timeout)),
            Family::Speechmatics => Arc::new(Speechmatics::new().with_timeout(timeout)),
            Family::Revai => Arc::new(RevAi::new().with_timeout(timeout)),
            Family::Deepgram => Arc::new(Deepgram::new().with_timeout(timeout)),
            Family::Assemblyai => Arc::new(AssemblyAi::new().with_timeout(timeout)),
            Family::Rime => Arc::new(Rime::new().with_timeout(timeout)),
            Family::Murf => Arc::new(Murf::new().with_timeout(timeout)),
            Family::FishAudio => Arc::new(FishAudio::new().with_timeout(timeout)),
            Family::Inworld => Arc::new(Inworld::new().with_timeout(timeout)),
            Family::Bfl => Arc::new(Bfl::new().with_timeout(timeout)),
            Family::Recraft => Arc::new(Recraft::new().with_timeout(timeout)),
            Family::Ideogram => Arc::new(Ideogram::default().with_timeout(timeout)),
            Family::Bria => Arc::new(Bria::default().with_timeout(timeout)),
            Family::Runway => Arc::new(DirectVideo::runway(timeout)),
            Family::Ltx => Arc::new(DirectVideo::ltx(timeout)),
        }
    }

    /// Live transcription uses a separate boundary from finite media jobs.
    pub fn stream_adapter(
        &self,
        timeout: Duration,
    ) -> Option<Arc<dyn crate::engine::stream::StreamEngine>> {
        if self.family == Family::Openai && self.engine.kind == Kind::StreamTranscribe {
            Some(Arc::new(OpenAi::new().with_timeout(timeout)))
        } else {
            None
        }
    }

    /// The phone opens the media connection; this adapter manages the interaction and its passes.
    pub fn gemini_live_adapter(
        &self,
        timeout: Duration,
    ) -> Option<Arc<dyn crate::gemini_live::GeminiLiveEngine>> {
        (self.family == Family::GeminiLive && self.engine.kind == Kind::Realtime)
            .then(|| Arc::new(crate::gemini_live::GeminiLive::new(timeout)) as Arc<_>)
    }

    /// Voice and Media creates the session from the phone's offer and joins it
    /// from its own server connection.
    pub fn openai_live_adapter(
        &self,
        timeout: Duration,
    ) -> Option<Arc<dyn crate::openai_live::OpenaiLiveEngine>> {
        (self.family == Family::OpenaiLive && self.engine.kind == Kind::Realtime)
            .then(|| Arc::new(crate::openai_live::OpenaiLive::new(timeout)) as Arc<_>)
    }
}

/// An adapter behind the facts of its row. It gets media types as the row spells
/// them: a request may write `Audio/WAV` or add parameters, and the adapters
/// compare plain strings. It never gets a clip length that the row doesn't offer.
struct Dispatched {
    formats: Vec<String>,
    reference_formats: Vec<String>,
    clip_seconds: Option<Vec<u64>>,
    adapter: Arc<dyn Engine>,
}

impl Dispatched {
    fn checked(&self, mut request: EngineRequest) -> Result<EngineRequest, Refusal> {
        if let (JobInput::Video(input), Some(lengths)) =
            (&request.request.input, &self.clip_seconds)
        {
            if !lengths.contains(&input.duration_s) {
                return Err(invalid_request("input.duration_s"));
            }
        }
        let (format, references) = match &mut request.request.input {
            JobInput::Transcribe(input) => (Some(&mut input.audio.mime), None),
            JobInput::Synthesize(input) => (Some(&mut input.format), None),
            JobInput::Image(input) => (input.format.as_mut(), input.references.as_mut()),
            JobInput::Video(input) => (input.format.as_mut(), input.references.as_mut()),
            _ => (None, None),
        };
        if let Some(mime) = format {
            respell(&self.formats, mime);
        }
        for reference in references.into_iter().flatten() {
            respell(&self.reference_formats, &mut reference.mime);
        }
        Ok(request)
    }
}

#[async_trait]
impl Engine for Dispatched {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        self.adapter.decoded_duration_ms(request).await
    }

    fn time_limit(&self, request: &EngineRequest) -> Option<Duration> {
        self.adapter.time_limit(request)
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        self.adapter.run(self.checked(request)?).await
    }

    async fn run_with_cancel(
        &self,
        request: EngineRequest,
        cancel: &CancelSlot,
    ) -> Result<EngineReport, Refusal> {
        self.adapter
            .run_with_cancel(self.checked(request)?, cancel)
            .await
    }
}

fn respell(declared: &[String], mime: &mut String) {
    let Some(row) = declared.iter().find(|row| mime_matches(row, mime)) else {
        return;
    };
    let mut spelled = row.split(';').next().unwrap_or(row).trim().to_owned();
    // Raw PCM is the one type without a header: only its parameters say how to
    // read it, so they go along to the vendor.
    if spelled.eq_ignore_ascii_case("audio/l16") {
        for (name, value) in mime
            .split(';')
            .skip(1)
            .filter_map(|parameter| parameter.split_once('='))
        {
            spelled.push(';');
            spelled.push_str(&name.trim().to_ascii_lowercase());
            spelled.push('=');
            spelled.push_str(value.trim().trim_matches('"'));
        }
    }
    *mime = spelled;
}

pub fn parse_rows(sources: &[&str]) -> Result<Vec<EngineRow>, String> {
    let mut rows = Vec::new();
    for source in sources {
        rows.extend(
            serde_json::from_str::<Vec<EngineRow>>(source)
                .map_err(|_| "engine rows do not parse".to_owned())?,
        );
    }
    let mut keys = BTreeSet::new();
    for row in &rows {
        if row.family == Family::GeminiLive
            && (row.engine.provider != "google"
                || crate::gemini_live::LiveModel::from_name(&row.engine.model).is_none()
                || row.engine.local
                || row.path != "interactions")
        {
            return Err("Gemini Live is a remote Google Live 1 or Live Duplex 1 engine".into());
        }
        if row.family == Family::OpenaiLive
            && (row.engine.provider != "openai"
                || row.engine.model != crate::openai_live::MODEL
                || row.engine.local
                || row.path != crate::openai_live::PATH)
        {
            return Err("GPT-Live is a remote OpenAI GPT-Live 1.2 engine on live/sessions".into());
        }
        if !matches!(
            (row.family, &row.engine.kind),
            (
                Family::Openai,
                Kind::Transcribe | Kind::Image | Kind::StreamTranscribe
            ) | (
                Family::Gemini,
                Kind::Transcribe | Kind::Synthesize | Kind::Image
            ) | (Family::Elevenlabs, Kind::Synthesize)
                | (Family::GeminiInteractions, Kind::Transcribe | Kind::Video)
                | (Family::GeminiLive | Family::OpenaiLive, Kind::Realtime)
                | (Family::Fal, Kind::Synthesize | Kind::Image | Kind::Video)
                | (
                    Family::Replicate | Family::Runway | Family::Ltx,
                    Kind::Video
                )
                | (
                    Family::Rime | Family::Murf | Family::FishAudio | Family::Inworld,
                    Kind::Synthesize
                )
                | (Family::Speechmatics | Family::Revai, Kind::Transcribe)
                | (Family::Deepgram | Family::Assemblyai, Kind::Transcribe)
                | (Family::Bfl | Family::Recraft, Kind::Image)
                | (Family::Ideogram | Family::Bria, Kind::Image)
        ) {
            return Err("family has no request shape for kind".into());
        }
        if !keys.insert(row.key()) {
            return Err("duplicate kind, provider and model".into());
        }
        if row.rate_keys.is_empty() {
            return Err("engine has no rate keys".into());
        }
        if row.video_reference_count.is_some()
            && (row.family != Family::Fal
                || row.engine.kind != Kind::Video
                || row.video_reference_count != Some(1)
                || row.engine.aspect_ratios.is_some()
                || row
                    .engine
                    .reference_formats
                    .as_ref()
                    .is_none_or(Vec::is_empty)
                || row.engine.max_input_bytes.is_none())
        {
            return Err(
                "a video start picture needs formats and a byte limit, not aspect ratios".into(),
            );
        }
        if row.path.starts_with('/')
            || row.path.contains([':', '?', '#', '\\'])
            || row.path.contains("//")
            || row.path.contains("..")
            || row.path.contains('%')
        {
            return Err("engine path must be relative".into());
        }
    }
    Ok(rows)
}

pub fn compiled_rows() -> Result<Vec<EngineRow>, String> {
    parse_rows(&COMPILED_ROWS)
}

/// Preserve the catalog base's path prefix instead of URL-joining it away.
/// An empty path addresses the base itself, with a trailing slash.
pub fn request_url(wire_api: &str, row: &EngineRow) -> String {
    let mut url = format!("{}/{}", wire_api.trim_end_matches('/'), row.path);
    if row.family == Family::Gemini && !row.path.is_empty() {
        url.push('/');
        url.push_str(&format!("{}:generateContent", row.engine.model));
    }
    url
}

/// Seeded API prefixes used until catalog answers supply the bases at runtime.
pub fn seed_wire_api(provider: &str) -> Option<&'static str> {
    match provider {
        "openai" => Some("https://api.openai.com/v1"),
        "google" => Some("https://generativelanguage.googleapis.com/v1beta"),
        _ => None,
    }
}

#[cfg(feature = "test-fakes")]
pub fn synthetic_inventory(facts: &[Fact]) -> (Vec<EngineRow>, Arc<dyn EngineBases>) {
    let rows: Vec<_> = facts
        .iter()
        // The stream harness uses an injected adapter and the normal stream setup
        // even for a test fact marked local. Production has no local stream row.
        .filter(|fact| !fact.local || fact.kind == Kind::StreamTranscribe)
        .map(|fact| EngineRow {
            engine: fact.clone(),
            family: Family::Openai,
            path: "fake".into(),
            rate_keys: vec!["rate.input_audio.per_second".into()],
            min_duration_s: None,
            durations_s: None,
            video_reference_count: None,
            knobs: FamilyKnobs::default(),
        })
        .collect();
    let bases: BTreeMap<_, _> = rows
        .iter()
        .map(|row| {
            (
                row.key(),
                seed_wire_api(&row.engine.provider)
                    .unwrap_or("http://127.0.0.1")
                    .into(),
            )
        })
        .collect();
    (rows, Arc::new(bases))
}

#[cfg(test)]
mod tests;
