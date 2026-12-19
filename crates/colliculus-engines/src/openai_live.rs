//! OpenAI's GPT-Live sessions, where Voice and Media creates the call with the
//! phone's WebRTC offer and then drives it over OpenAI's server connection.
//! Routing, vault reads and durable call state belong to the caller.

pub const MODEL: &str = "gpt-live-1.2";
/// The session's request path under the catalog's `wire.api` prefix.
pub const PATH: &str = "live/sessions";
/// OpenAI's own default for `audio.output.voice`.
pub const DEFAULT_VOICE: &str = "marin";

/// Output voices by API name, titled for the settings picker. OpenAI's voice
/// table lists every name below except the default, which the session accepts
/// as well. Titles carry the language and, where the table gives one, the
/// regional influence, so a person can find a voice that suits their language.
pub const CALL_VOICES: &[(&str, &str)] = &[
    (DEFAULT_VOICE, "Marin"),
    ("yomna", "Yomna (Arabic, Egyptian)"),
    ("nader", "Nader (Arabic, Egyptian)"),
    ("pearl", "Pearl (English, Australian)"),
    ("quartz", "Quartz (English, Australian)"),
    ("ripple", "Ripple (English, Australian)"),
    ("halo", "Halo (English, British)"),
    ("vesper", "Vesper (English, British)"),
    ("aabha", "Aabha (English, Indian)"),
    ("willow", "Willow (English, Irish)"),
    ("stone", "Stone (English, Irish)"),
    ("gleam", "Gleam (English, North American)"),
    ("meridian", "Meridian (English, North American)"),
    ("bossa", "Bossa (Portuguese, Brazilian)"),
    ("tempo", "Tempo (Portuguese, Brazilian)"),
    ("beacon", "Beacon (English, Filipino)"),
    ("delta", "Delta (English, Southern U.S.)"),
    ("cinder", "Cinder (English, Southern U.S.)"),
    ("calandria", "Calandria (Spanish, Argentine)"),
    ("compas", "Compás (Spanish, Argentine)"),
    ("hornero", "Hornero (Spanish, Argentine)"),
    ("luciernaga", "Luciérnaga (Spanish, Mexican)"),
    ("destello", "Destello (Spanish, Mexican)"),
    ("senda", "Senda (Spanish, Spain)"),
    ("lino", "Lino (Spanish, Spain)"),
    ("nuri", "Nuri (German)"),
    ("juni", "Juni (German)"),
    ("flitz", "Flitz (German)"),
    ("brise", "Brise (French)"),
    ("sillage", "Sillage (French)"),
    ("nira", "Nira (Hindi)"),
    ("harema", "Harema (Japanese)"),
    ("shida", "Shida (Japanese)"),
    ("noeul", "Noeul (Korean)"),
    ("sandeul", "Sandeul (Korean)"),
    ("bailin", "Bailin (Mandarin Chinese)"),
    ("tanyang", "Tanyang (Mandarin Chinese)"),
    ("yaz", "Yaz (Turkish)"),
    ("orkun", "Orkun (Turkish)"),
];
