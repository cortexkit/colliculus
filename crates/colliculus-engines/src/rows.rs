//! Compiled engine inventory. Protocol shapes stay in the family adapters.

pub mod reservation;

use crate::{
    assemblyai::AssemblyAi, bfl::Bfl, bria::Bria, deepgram::Deepgram, direct_video::DirectVideo,
    elevenlabs::Elevenlabs, engine::Engine, fal::Fal, fish_audio::FishAudio, gemini::Gemini,
    gemini_interactions::GeminiInteractions, ideogram::Ideogram, inworld::Inworld, murf::Murf,
    openai::OpenAi, recraft::Recraft, replicate::Replicate, revai::RevAi, rime::Rime,
    speechmatics::Speechmatics,
};
use cortexkit_role_media::{
    bias::BiasTerm,
    describe::{Engine as Fact, Kind},
    jobs::JobInput,
    realtime::RealtimePurpose,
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
    #[serde(default)]
    pub purposes: Vec<cortexkit_role_media::realtime::RealtimePurpose>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transcription_model: Option<String>,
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

    pub fn adapter(&self, timeout: Duration) -> Arc<dyn Engine> {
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
            Family::Fal => Arc::new(Fal::new().with_timeout(timeout)),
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

    /// Phone calls mint and observe sessions rather than submitting finite jobs.
    pub fn realtime_adapter(
        &self,
        timeout: Duration,
    ) -> Option<Arc<dyn crate::engine::realtime::RealtimeEngine>> {
        if self.family == Family::Openai && self.engine.kind == Kind::Realtime {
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
        if row.engine.kind == Kind::Realtime && row.purposes.is_empty() {
            return Err("realtime engine has no purposes".into());
        }
        if row.family == Family::GeminiLive
            && (row.purposes != [RealtimePurpose::VoiceFront]
                || row.engine.provider != "google"
                || crate::gemini_live::LiveModel::from_name(&row.engine.model).is_none()
                || row.engine.local
                || row.path != "interactions")
        {
            return Err(
                "Gemini Live is a remote Google Live 1 or Live Duplex 1 voice-front engine".into(),
            );
        }
        if row.family == Family::OpenaiLive
            && (row.purposes != [RealtimePurpose::VoiceFront]
                || row.engine.provider != "openai"
                || row.engine.model != crate::openai_live::MODEL
                || row.engine.local
                || row.path != crate::openai_live::PATH)
        {
            return Err(
                "GPT-Live is a remote OpenAI GPT-Live 1.2 voice-front engine on live/sessions"
                    .into(),
            );
        }
        // Live sessions transcribe both sides themselves, so neither needs a
        // separate transcription model.
        let needs_transcription = !matches!(row.family, Family::GeminiLive | Family::OpenaiLive)
            && row.engine.kind == Kind::Realtime
            && row.purposes.contains(&RealtimePurpose::VoiceFront);
        if needs_transcription != row.transcription_model.is_some()
            || row
                .transcription_model
                .as_ref()
                .is_some_and(|model| model.trim().is_empty())
        {
            return Err(
                "transcription model is required only for voice-front realtime rows".into(),
            );
        }
        if !matches!(
            (row.family, &row.engine.kind),
            (
                Family::Openai,
                Kind::Transcribe | Kind::Image | Kind::StreamTranscribe | Kind::Realtime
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
        .filter(|fact| !fact.local)
        .map(|fact| EngineRow {
            engine: fact.clone(),
            family: Family::Openai,
            path: "fake".into(),
            rate_keys: vec!["rate.input_audio.per_second".into()],
            purposes: if fact.kind == Kind::Realtime {
                vec![RealtimePurpose::Dictation, RealtimePurpose::VoiceFront]
            } else {
                vec![]
            },
            knobs: FamilyKnobs::default(),
            transcription_model: (fact.kind == Kind::Realtime)
                .then(|| "gpt-live-transcribe".into()),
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
