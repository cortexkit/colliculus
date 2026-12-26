//! Generates the exchanges about transcription on the computer itself. A fake Local AI
//! Engine stands in for the real one; everything else is the real handler.

use super::{canonical_exchanges, check_drift, configure_subject, submit, Route, AGENT, WAV};
use crate::harness::Harness;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_module::{
    config::{LocalSpeechModel, LocalSpeechSettings, VoiceMessageOrder},
    describe::EngineCatalog,
    peers::{
        fake::{LocalAiFake, LocalJob},
        local_speech::LocalSpeech,
    },
};
use cortexkit_role_media::{
    bias::{BiasLimit, BiasUnit},
    describe::{Engine, Kind, LatencyClass},
};
use cortexkit_role_media_conformance::subject::{Agent, MediaSubject};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::Duration};

const DESKTOP: Route<'_> = Route::DesktopApp;
const LOCAL_MODEL: &str = "qwen3-asr-1.7b";

struct Subject {
    harness: Harness,
    fake: Arc<LocalAiFake>,
    speech: Arc<LocalSpeech>,
    ids: BTreeMap<String, String>,
}

impl Subject {
    async fn new() -> Self {
        let harness = Harness::new().await.unwrap();
        let fake = Arc::new(LocalAiFake::default());
        let speech = fake.client();
        speech.configure(LocalSpeechSettings {
            order: VoiceMessageOrder::LocalFirst,
            model: LocalSpeechModel::Qwen3Asr,
        });
        *harness.fixtures.local_speech.write().unwrap() = Some(speech.clone());
        Self {
            harness,
            fake,
            speech,
            ids: BTreeMap::new(),
        }
    }

    async fn context_exchanges(&self) -> [Value; 2] {
        configure_subject(
            &self.harness,
            vec![
                Agent::new(AGENT, "reserved:example-owner"),
                Agent::new("example-colleague", "reserved:example-owner"),
            ],
        )
        .await;
        self.harness
            .handler()
            .await
            .with_local_speech(self.speech.clone());
        let ask =
            |tag, params| DESKTOP.exchange(&self.harness, tag, "context.for_agent", params, None);

        let params = json!({"agent_id":AGENT,"purpose":"bias"});
        let local = ask("context_for_agent_local_first", params.clone()).await;
        let local_pack = &local["answer"]["result"];
        assert_eq!(local_pack["privacy"]["transcribe"]["order"], "local_first");
        let mut conditional = params;
        conditional["if_version"] = local_pack["version"].clone();
        assert_eq!(
            ask("local_unchanged", conditional.clone()).await["answer"]["result"],
            json!({"unchanged":true,"version":local_pack["version"]})
        );

        self.speech.configure(LocalSpeechSettings {
            order: VoiceMessageOrder::OnlineFirst,
            model: LocalSpeechModel::Qwen3Asr,
        });
        let online = ask("context_for_agent_online_first", conditional.clone()).await;
        let online_pack = &online["answer"]["result"];
        assert_eq!(
            online_pack["privacy"]["transcribe"]["order"],
            "online_first"
        );
        assert_ne!(online_pack["version"], local_pack["version"]);
        assert_eq!(online_pack["terms"], local_pack["terms"]);
        assert_eq!(online_pack["built_at_ms"], local_pack["built_at_ms"]);
        conditional["if_version"] = online_pack["version"].clone();
        assert_eq!(
            ask("online_unchanged", conditional).await["answer"]["result"],
            json!({"unchanged":true,"version":online_pack["version"]})
        );
        self.speech.configure(LocalSpeechSettings {
            order: VoiceMessageOrder::LocalFirst,
            model: LocalSpeechModel::Qwen3Asr,
        });
        [local, online]
    }

    /// What the module declares now, beside one engine at a provider.
    async fn declaration(&self) -> Vec<u8> {
        self.speech.refresh().await;
        let offer = self.speech.offer();
        let mut cloud = Engine::new(
            Kind::Transcribe,
            "openai".into(),
            "gpt-transcribe".into(),
            false,
            vec!["audio/wav".into()],
            LatencyClass::Interactive,
        );
        cloud.max_duration_ms = Some(1_500_000);
        cloud.max_input_bytes = Some(26_214_400);
        cloud.bias_limit = Some(BiasLimit::new(BiasUnit::Phrase, 50));
        let engines = [cloud].into_iter().chain(offer.engines).collect();
        *self.harness.fixtures.catalog.write().unwrap() =
            EngineCatalog::from_engines(engines).prefer_local_transcription(&offer.preferred);
        self.harness.restart().await.unwrap();
        let manifest = self.harness.handler().await.manifest().unwrap();
        let declaration = &manifest.role_declarations["media-provider/v1"];
        let mut bytes = serde_json::to_vec_pretty(declaration).unwrap();
        bytes.push(b'\n');
        bytes
    }

    /// Sends a voice message to the local engine and, once it is over, asks `method`.
    async fn ended(&mut self, tag: &str, method: &str, job: LocalJob) -> Value {
        self.fake.script([job]);
        let wav = STANDARD.decode(WAV).unwrap();
        let audio = json!({"mime":"audio/wav","bytes":wav.len(),
            "sha256":format!("{:x}", Sha256::digest(&wav)),"data":WAV});
        let mut params = submit(audio, &format!("example-local-{tag}"));
        params["model"] = json!(LOCAL_MODEL);
        let accepted = DESKTOP
            .exchange(&self.harness, "setup", "media.submit", params, None)
            .await;
        let id = accepted["answer"]["result"]["job_id"]
            .as_str()
            .unwrap_or_else(|| panic!("{tag}: {accepted}"))
            .to_owned();
        let name = format!("example-job-{tag}").replace('_', "-");
        self.ids.insert(id.clone(), name);
        let job = json!({"job_id":id});
        // Paused time makes this limit only a guard against a job that never ends.
        tokio::time::timeout(Duration::from_secs(3_600), async {
            loop {
                self.harness.handler().await.settle().await.unwrap();
                let status = DESKTOP
                    .exchange(&self.harness, "poll", "media.status", job.clone(), None)
                    .await;
                let status = &status["answer"]["result"]["status"];
                if status != "queued" && status != "running" {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{tag}: the job never ended"));
        DESKTOP
            .exchange(&self.harness, tag, method, job, None)
            .await
    }
}

async fn served() -> BTreeMap<String, Vec<u8>> {
    let mut subject = Subject::new().await;
    let mut exchanges = Vec::from(subject.context_exchanges().await);
    let without = subject.declaration().await;
    // An engine whose speed nobody has measured is offered, but not recommended.
    subject.fake.install(LOCAL_MODEL, None);
    let listed = subject.declaration().await;
    subject.fake.install(LOCAL_MODEL, Some(4.0));
    let preferred = subject.declaration().await;

    exchanges.extend([
        subject
            .ended(
                "result_done",
                "media.result",
                LocalJob::Done(json!({"text":"Please open the example project.",
                    "words":[],"no_speech":false,"language":"en"})),
            )
            .await,
        subject
            .ended(
                "result_no_speech",
                "media.result",
                LocalJob::Done(json!({"text":"","words":[],"no_speech":true})),
            )
            .await,
        subject
            .ended(
                "status_language_not_supported",
                "media.status",
                LocalJob::Failed(json!({"code":"language_not_supported","class":"permanent",
                    "message":"example","detail":{"language":"tr"}})),
            )
            .await,
        subject
            .ended(
                "status_model_not_installed",
                "media.status",
                LocalJob::Refused(json!({"code":"model_not_installed","message":"example",
                    "detail":{"class":"permanent","download_op":"models.download"}})),
            )
            .await,
    ]);
    subject.harness.shutdown().await.unwrap();
    let mut files = canonical_exchanges(exchanges, &subject.ids);
    files.extend([
        ("declaration_listed.json".into(), listed),
        ("declaration_preferred.json".into(), preferred),
        ("declaration_without.json".into(), without),
    ]);
    files
}

#[tokio::test(start_paused = true)]
async fn local_speech_samples_replay_served_handler_bytes() {
    check_drift(
        &PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../samples/local-speech-v1"),
        served().await,
        "COLLICULUS_REGENERATE_LOCAL_SPEECH_SAMPLES",
    );
}
