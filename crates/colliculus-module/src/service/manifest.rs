use subc_protocol::call_mode::CALL_MODES_CAPABILITY;
use subc_protocol::manifest::{
    build_provenance, BuildGitShaAbsenceReason, CapabilityDeclarations, Concurrency,
    ManagementOperation, ManagementOperationKind, ManifestProvenance, ModuleManifest,
    OperationPayload, ProviderRole, Tool,
};
use subc_protocol::peer::OPERATOR_APP_CAPABILITY;
use subc_protocol::scope::SCOPE_FEDERATED_CAPABILITY;

use super::internal_error;
use crate::config::DEFAULT_CALL_MODEL;
use cortexkit_role_media::errors::Refusal;
use cortexkit_role_tool_display::NOTICE_RECORD_WRITER_CAPABILITY;
use cortexkit_role_tool_provider::{PROVIDES as TOOL_PROVIDER_CAPABILITY, TOOL_VIEWS_CAPABILITY};

pub const MUTATIONS: &[&str] = &[
    "media.stream_transcribe",
    "media.stream_audio",
    "realtime.call_started",
    "realtime.call_ended",
    "realtime.tool_call",
    "realtime.call_report",
    "media.upload_begin",
    "media.upload_append",
    "media.upload_commit",
    "media.submit",
    "media.cancel",
    "usage.ack",
];
pub const QUERIES: &[&str] = &[
    "realtime.token",
    "realtime.watch",
    "media.upload_status",
    "media.read",
    "media.status",
    "media.result",
    "context.for_agent",
    "usage.read",
    "role.describe",
];

// Module management operations are deliberately outside the media role contract.
pub const MODULE_MUTATIONS: &[&str] = &["colliculus.eval_start", "voice_front.reply"];
pub const OPERATOR_QUERIES: &[&str] = &["colliculus.eval_status", "colliculus.unpriced_engines"];

fn manifest_tools() -> Vec<Tool> {
    vec![Tool {
        name: super::media_tools::NAME.into(),
        description: Some(super::media_tools::catalog::description()),
        execution_mode: subc_protocol::manifest::ExecutionMode::Unfenceable,
        schema: super::media_tools::schema(),
    }]
}

/// An operation a person can switch off for a phone. Connected
/// Devices shows the title and the description on that page.
pub struct PhoneOperation {
    pub name: &'static str,
    pub title: &'static str,
    pub description: &'static str,
}

/// The operations a paired phone, or a desktop app paired from another
/// computer, may call through Connected Devices:
/// voice messages, phone dictation keys and calls. Computer dictation streams,
/// usage reads and operator tools stay off this list, so the phone gets them
/// from no declaration.
pub const PHONE_OPERATIONS: &[PhoneOperation] = &[
    PhoneOperation {
        name: "context.for_agent",
        title: "Read spelling hints",
        description: "The names of your Fonsos, projects and modules. They go with a recording so that they are spelled right.",
    },
    PhoneOperation {
        name: "media.cancel",
        title: "Cancel a job",
        description: "Stops a recording from being transcribed, or another job that is still running.",
    },
    PhoneOperation {
        name: "media.read",
        title: "Load a finished file",
        description: "Loads audio, images or video that a finished job made.",
    },
    PhoneOperation {
        name: "media.result",
        title: "Read a finished text",
        description: "The text of a voice message, or the result of another job.",
    },
    PhoneOperation {
        name: "media.status",
        title: "See how a job is going",
        description: "Whether a job waits, runs, is finished or has failed.",
    },
    PhoneOperation {
        name: "media.submit",
        title: "Turn a voice message into text",
        description: "Starts a job, such as transcribing a voice message. It uses your provider keys and can cost money.",
    },
    PhoneOperation {
        name: "media.upload_append",
        title: "Send the parts of a recording",
        description: "Sends the next part of a recording to this computer.",
    },
    PhoneOperation {
        name: "media.upload_begin",
        title: "Start sending a recording",
        description: "Begins to send a recording to this computer.",
    },
    PhoneOperation {
        name: "media.upload_commit",
        title: "Finish sending a recording",
        description: "Tells this computer that the recording is complete.",
    },
    PhoneOperation {
        name: "media.upload_status",
        title: "Check what was sent",
        description: "How much of a recording has arrived, for going on after a lost connection.",
    },
    PhoneOperation {
        name: "realtime.call_ended",
        title: "End a call",
        description: "Ends a call and closes its access to the provider.",
    },
    PhoneOperation {
        name: "realtime.call_report",
        title: "Keep a record of a call",
        description: "What was said and used in a call, for the transcript and the cost.",
    },
    PhoneOperation {
        name: "realtime.call_started",
        title: "Begin a call",
        description: "Tells this computer that a call is connected.",
    },
    PhoneOperation {
        name: "realtime.token",
        title: "Call a Fonso",
        description: "Gets short-lived access to the provider for one call. It uses your provider keys and costs money.",
    },
    PhoneOperation {
        name: "realtime.tool_call",
        title: "Ask your Fonso during a call",
        description: "Passes a question or a request from a call on to your Fonso.",
    },
    PhoneOperation {
        name: "realtime.watch",
        title: "Hear from your Fonso during a call",
        description: "Receives your Fonso's answers, and the end of the call.",
    },
    PhoneOperation {
        name: "role.describe",
        title: "See what Voice and Media can do",
        description: "The media jobs and calls that this computer offers.",
    },
];

/// Connected Devices grants these operations to a paired phone running a
/// release build of the app (a simulator or development build gets none) and
/// to a desktop app paired from another computer, so the person never has to
/// approve each one by hand.
fn phone_declarations() -> subc_protocol::provider_declarations::ProviderDeclarations {
    let operations = PHONE_OPERATIONS
        .iter()
        .map(|operation| {
            serde_json::json!({
                "surface": "management", "name": operation.name, "audience": ["app", "phone"],
                "title": operation.title, "description": operation.description,
            })
        })
        .collect::<Vec<_>>();
    let serde_json::Value::Object(callosum) =
        serde_json::json!({"version": 1, "phone_operations": operations})
    else {
        unreachable!()
    };
    [("callosum".to_owned(), callosum)].into()
}

pub fn manifest() -> Result<ModuleManifest, Refusal> {
    manifest_for(
        &crate::describe::EngineCatalog::default(),
        super::IMAGE_TOOLS_ENABLED,
        DEFAULT_CALL_MODEL,
    )
}

pub(super) fn manifest_for(
    catalog: &crate::describe::EngineCatalog,
    image_tools_enabled: bool,
    call_model: &str,
) -> Result<ModuleManifest, Refusal> {
    let operations = MUTATIONS
        .iter()
        .chain(MODULE_MUTATIONS.iter())
        .map(|name| (name, ManagementOperationKind::Mutate))
        .chain(
            QUERIES
                .iter()
                .chain(OPERATOR_QUERIES.iter())
                .map(|name| (name, ManagementOperationKind::Query)),
        )
        .map(|(name, kind)| ManagementOperation {
            name: (*name).into(),
            kind,
            description: None,
        })
        .collect();
    Ok(
        ModuleManifest::builder("colliculus", env!("CARGO_PKG_VERSION"))
            .display_name(Some("Voice and Media".into()))
            .map_err(|error| internal_error(&error.to_string()))?
            .module_name(Some("Colliculus".into()))
            .map_err(|error| internal_error(&error.to_string()))?
            .icon("mic")
            .map_err(|error| internal_error(&error.to_string()))?
            .registration_channel(true)
            // Colliculus loads no plugins or other third-party code in its process.
            .hosts_third_party_code(false)
            .provider_declarations(Some(phone_declarations()))
            .provides(vec![
                ProviderRole::ManagementSurface {
                    operations,
                    config_schema: serde_json::json!({}),
                    observability: vec![],
                    identity_scope: vec![],
                    concurrency: Concurrency::ModuleManaged,
                },
                ProviderRole::ToolProvider {
                    tools: image_tools_enabled.then(manifest_tools).unwrap_or_default(),
                    identity_scope: vec![],
                    concurrency: Concurrency::ModuleManaged,
                    emits_push: false,
                    sub_supervises: false,
                },
            ])
            .capabilities(Some(CapabilityDeclarations {
                provides: [
                    "media-provider/v1".into(),
                    "doctor/v1".into(),
                    SCOPE_FEDERATED_CAPABILITY.into(),
                    // Asks the daemon to mark routes the Alfonso desktop app
                    // opened, so it can read name lists without opening them
                    // to every local operator connection.
                    OPERATOR_APP_CAPABILITY.into(),
                    "head-session-voice-front/v1".into(),
                    NOTICE_RECORD_WRITER_CAPABILITY.into(),
                    TOOL_PROVIDER_CAPABILITY.into(),
                    // The management route still describes only the media role.
                    // Tool-provider discovery runs on its own route.
                    TOOL_VIEWS_CAPABILITY.into(),
                    // Lets the daemon route calls from code programs and from
                    // automations here. The handler reads the mode of every
                    // route: programs may call the media tool, and neither may
                    // call the operations that act for the apps.
                    CALL_MODES_CAPABILITY.into(),
                ]
                .into_iter()
                .chain(
                    image_tools_enabled
                        .then(|| {
                            [
                                super::image_tool::CAPABILITY.into(),
                                subc_protocol::scope::WORKER_RUNS_CAPABILITY.into(),
                            ]
                        })
                        .into_iter()
                        .flatten(),
                )
                .collect(),
                requires: vec![],
                must_never_reach: vec![],
            }))
            .role_declarations(role_declarations(catalog, call_model)?)
            .operation_payload(
                [
                    (
                        "media.upload_append".into(),
                        OperationPayload::new(2_097_152),
                    ),
                    (
                        "realtime.call_report".into(),
                        OperationPayload::new(262_144),
                    ),
                    (
                        "realtime.call_ended".into(),
                        OperationPayload::new(1_048_576),
                    ),
                ]
                .into(),
            )
            .flow_operations(Some(
                super::handler::PROGRAM_OPERATIONS
                    .iter()
                    .map(|name| (*name).into())
                    .collect(),
            ))
            .operation_delivery(
                [(
                    "realtime.watch".into(),
                    subc_protocol::manifest::OperationDelivery::Watch,
                )]
                .into(),
            )
            .provenance(Some(provenance()))
            .build(),
    )
}

pub(super) fn role_declarations(
    catalog: &crate::describe::EngineCatalog,
    call_model: &str,
) -> Result<std::collections::BTreeMap<String, serde_json::Map<String, serde_json::Value>>, Refusal>
{
    let declaration =
        serde_json::to_value(&catalog.facts).map_err(|_| internal_error("describe encoding"))?;
    let consumers = serde_json::to_value(consumer_declarations(call_model))
        .map_err(|_| internal_error("consumer encoding"))?;
    let object = |value: serde_json::Value, what| {
        value
            .as_object()
            .cloned()
            .ok_or_else(|| internal_error(what))
    };
    Ok([
        (
            "media-provider/v1".into(),
            object(declaration, "describe shape")?,
        ),
        ("routing/v1".into(), object(consumers, "consumer shape")?),
    ]
    .into())
}

/// Routing demand level for voice messages; see `consumer_declarations`.
const VOICE_MESSAGE_LEVEL: u8 = 75;

/// Keep the voice-front choice separate from dictation even when both providers
/// are available: routing matches realtime kinds, not call purposes.
fn realtime_ladder(
    purpose: cortexkit_role_media::realtime::RealtimePurpose,
    call_model: &str,
) -> Vec<String> {
    use cortexkit_role_media::{describe::Kind, realtime::RealtimePurpose};

    colliculus_engines::rows::compiled_rows()
        .unwrap_or_default()
        .into_iter()
        .filter(|row| row.engine.kind == Kind::Realtime && row.purposes.contains(&purpose))
        .filter_map(|row| {
            let model = row.engine.model;
            let catalog = format!("{}/{model}", row.engine.provider);
            (purpose != RealtimePurpose::VoiceFront || catalog == call_model).then_some((
                row.engine.provider,
                model,
                catalog,
            ))
        })
        .flat_map(|(provider, model, catalog)| {
            (provider == "openai")
                .then(|| format!("openai-platform/{model}"))
                .into_iter()
                .chain(std::iter::once(catalog))
        })
        .collect()
}

pub(super) fn consumer_declarations(
    call_model: &str,
) -> cortexkit_role_routing::ConsumerDeclarations {
    use cortexkit_role_media::realtime::RealtimePurpose;
    use cortexkit_role_routing::{
        declarations::{ConsumerDeclaration, DemandDefaults},
        placement::Kind,
    };
    // Only Colliculus can select on behalf of an Alfonso for the media tools.
    let agent = |name: &str, kind| {
        ConsumerDeclaration::new(format!("colliculus.agent.{name}")).with_defaults(
            DemandDefaults::new()
                .with_kind(kind)
                .with_selectors(vec!["colliculus".into()]),
        )
    };
    let realtime = |name: &str, purpose: RealtimePurpose| {
        ConsumerDeclaration::new(format!("colliculus.{name}")).with_defaults(
            DemandDefaults::new()
                .with_kind(Kind::Realtime)
                .with_selectors(vec!["callosum".into()])
                .with_ladder(realtime_ladder(purpose, call_model)),
        )
    };
    cortexkit_role_routing::ConsumerDeclarations::new().with_consumers(vec![
        // Voice messages ask for quality: at this level routing's bar sits above
        // the phone's own recognizer, so a remote engine is chosen whenever the
        // person's privacy setting lets audio leave the phone, and the phone's
        // recognizer remains the fallback when it does not. The level follows the
        // engines' measured accuracy on agent and project names.
        ConsumerDeclaration::new("colliculus.voice_message").with_defaults(
            DemandDefaults::new()
                .with_kind(Kind::Transcribe)
                // The phone selects through Connected Devices; the desktop app
                // selects on its own route, which the daemon marks as the
                // Alfonso app. Other local programs stay refused.
                .with_selectors(vec![
                    "callosum".into(),
                    super::handler::DESKTOP_APP_READER.into(),
                ])
                .with_iq(VOICE_MESSAGE_LEVEL),
        ),
        agent("image", Kind::Image),
        agent("video", Kind::Video),
        agent("speech", Kind::Synthesize),
        agent("transcription", Kind::Transcribe),
        // Computer dictation has no routing name yet. Its callers must be local,
        // and Callosum, the only selector these names list, is refused there;
        // no local app selects today. A name is added with its first selector.
        realtime("dictation_token", RealtimePurpose::Dictation),
        realtime("voice_front_token", RealtimePurpose::VoiceFront),
    ])
}

/// The commit this binary was built from, as the placement script and the
/// daemon read it from the manifest. build.rs stamps either a clean 40-hex
/// commit or `declined_dirty`; a dirty or git-less build declares the reason
/// instead of a commit, so it can never claim source it was not built from.
fn provenance() -> ManifestProvenance {
    build_provenance(Some(crate::version::BUILD_GIT_SHA), None, None).unwrap_or_else(|_| {
        build_provenance(None, None, None)
            .unwrap_or_default()
            .with_build_git_sha_absence_reason(Some(BuildGitShaAbsenceReason::DeclinedDirty))
    })
}
