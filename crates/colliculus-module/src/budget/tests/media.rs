use super::*;
use crate::catalog::CatalogClient;
use colliculus_core::{catalog::Rate, store::Store};
use cortexkit_role_media::describe::Kind;
use serde_json::{json, Value};

macro_rules! reply {
    ($file:literal) => {
        include_bytes!(concat!(
            "../../../test-vectors/fusiform-media-batch2/",
            $file
        ))
    };
}

struct RecordedReply(&'static [u8]);

#[async_trait]
impl PeerTransport for RecordedReply {
    async fn call(&self, method: &str, _: Value) -> Result<Vec<u8>, PeerError> {
        assert_eq!(method, "catalog.get");
        Ok(self.0.to_vec())
    }
}

async fn catalog(row: &EngineRow, reply: &'static [u8]) -> CatalogService {
    let mut store = Store::in_memory().unwrap();
    crate::service::migrate(&mut store).unwrap();
    let source = CatalogClient::new(Arc::new(RecordedReply(reply)));
    let catalog = CatalogService::new(
        Arc::new(Mutex::new(store)),
        Arc::new(source),
        crate::catalog::fake::ScriptedTrust::verified(),
    );
    catalog.refresh(row).await.unwrap();
    catalog
}

fn row(provider: &str, model: &str, kind: Kind) -> EngineRow {
    compiled_rows()
        .unwrap()
        .into_iter()
        .find(|row| row.key() == (kind.clone(), provider.into(), model.into()))
        .unwrap()
}

fn job(row: &EngineRow, input: Value) -> SubmitRequest {
    SubmitRequest::new(
        "fixture-job".into(),
        row.engine.kind.clone(),
        serde_json::from_value(input).unwrap(),
        row.engine.model.clone(),
    )
}

fn transcription(row: &EngineRow, language: Option<&str>, names: bool) -> SubmitRequest {
    let mut input = json!({
        "audio": {"mime":"audio/wav","bytes":1,"sha256":"0".repeat(64),"data":"AA=="}
    });
    if let Some(language) = language {
        input["language"] = json!(language);
    }
    if names {
        input["bias"] = json!({"terms":[{"text":"Juniper","weight":1.0}]});
    }
    job(row, input)
}

/// The answer to a Fonso's order while nothing in the catalog provides a budget, with
/// what the catalog and the supervisor list otherwise.
async fn order_without_a_provider(
    catalog: Result<Value, PeerError>,
    supervisor: Result<Value, PeerError>,
) -> Unanswered {
    use crate::{context::UsageReaderCatalog, peers::fake::RecordingContextInputs};
    use cortexkit_role_budget::{MediaKind, MediaSpend, MediaUse};

    struct NoProvider;
    #[async_trait]
    impl CapabilityDirectory for NoProvider {
        async fn modules(&self, _: &str) -> Result<Vec<String>, PeerError> {
            Ok(vec![])
        }
        async fn installed(&self, capability: &str) -> Result<bool, PeerError> {
            assert_eq!(capability, CONTRACT);
            Ok(false)
        }
    }
    let connect = || {
        Arc::new(CapabilityTransport::over_peer(
            CONTRACT,
            Arc::new(NoProvider),
            Fake::new(Vec::<Verdict>::new()),
            MEDIA_BOUND,
        ))
    };
    let lists = RecordingContextInputs::new();
    lists.script("catalog_list", vec![catalog]);
    lists.script("supervisor_list", vec![supervisor]);
    let budget = Budget::new(Arc::new(SpendingTracker {
        transport: connect(),
        media: Some(connect()),
        presence: Arc::new(UsageReaderCatalog(Arc::new(lists))),
        consumer: None,
    }));
    let request = VerdictRequest::new("fixture-order", cortexkit_role_budget::Kind::Media, 10)
        .with_agent_id("fixture-agent")
        .with_media(MediaSpend::new(
            MediaKind::Image,
            MediaUse::Alfonso,
            "fixture-provider",
            "fixture-model",
            "one image",
        ));
    budget.poll_media_verdict(request, None).await.unwrap_err()
}

#[tokio::test(start_paused = true)]
async fn budget_owner_swap_order_transport_sends_no_poll_or_withdrawal() {
    use cortexkit_role_budget::{MediaKind, MediaSpend, MediaUse};

    #[derive(Default)]
    struct Wire(Mutex<Vec<(&'static str, Value)>>);

    #[async_trait]
    impl PeerTransport for Wire {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
            let (method, body) = match method {
                VERDICT => (
                    VERDICT,
                    json!({"result": {
                        "decision": "pending", "limit": limit(), "card_id": "fixture-card"
                    }}),
                ),
                WITHDRAW => (WITHDRAW, json!({"result": {"withdrawn": true}})),
                other => panic!("unexpected method {other}"),
            };
            self.0.lock().unwrap().push((method, params));
            Ok(serde_json::to_vec(&body).unwrap())
        }
    }

    let listing = Fake::new(Vec::<Verdict>::new());
    listing.capabilities.lock().unwrap().extend([
        cortexkit_role_budget::BUDGET_MEDIA_CAPABILITY,
        cortexkit_role_budget::BUDGET_CARD_WAIT_CAPABILITY,
    ]);
    let wire = Arc::new(Wire::default());
    let budget = over(CapabilityTransport::over_peer(
        CONTRACT,
        Arc::new(Listing(listing.clone())),
        wire.clone(),
        MEDIA_BOUND,
    ));
    let request = VerdictRequest::new("fixture-order", cortexkit_role_budget::Kind::Media, 10)
        .with_agent_id("fixture-agent")
        .with_media(MediaSpend::new(
            MediaKind::Image,
            MediaUse::Alfonso,
            "fixture-provider",
            "fixture-model",
            "one image",
        ));
    let answer = budget.media_verdict(request.clone()).await.unwrap();
    assert!(matches!(answer.reply.verdict, Verdict::Pending { .. }));
    let approval = OwnedId {
        owner: answer.owner,
        id: request.request_id.clone(),
    };

    // The old route is cached, but the capability list now names another owner.
    listing.replace_owner();
    assert_eq!(
        budget
            .poll_media_verdict(request, Some(&approval.owner))
            .await
            .unwrap_err(),
        Unanswered::OtherOwner
    );
    assert_eq!(
        budget.withdraw(&approval).await.unwrap_err(),
        Unanswered::OtherOwner
    );
    assert_eq!(wire.0.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn the_tracker_counts_as_not_installed_only_if_no_list_has_it() {
    let list = |ids: &[&str]| {
        let modules: Vec<_> = ids.iter().map(|id| json!({"module_id": id})).collect();
        Ok(json!({"modules": modules}))
    };
    for (catalog, supervisor) in [
        // It has just been started, and its entry doesn't say yet what it provides.
        (list(&["astrocyte"]), list(&[])),
        (list(&["other"]), list(&["other", "astrocyte"])),
        (list(&[]), Err(PeerError::Unavailable)),
        (Err(PeerError::Unavailable), list(&[])),
    ] {
        let answer = order_without_a_provider(catalog, supervisor).await;
        assert_eq!(answer, Unanswered::Unavailable);
    }
    let answer = order_without_a_provider(list(&["other"]), list(&["other"])).await;
    assert_eq!(answer, Unanswered::NotInstalled);
}

#[tokio::test]
async fn an_incomplete_catalog_cannot_enable_untracked_spending() {
    let catalog = Ok(json!({"modules": [], "catalog_complete": false}));
    let supervisor = Ok(json!({"modules": []}));
    assert_eq!(
        order_without_a_provider(catalog, supervisor).await,
        Unanswered::Unavailable
    );
    let catalog = Ok(json!({"modules": [], "catalog_complete": true}));
    assert_eq!(
        order_without_a_provider(catalog, Err(PeerError::Unavailable)).await,
        Unanswered::NotInstalled
    );
}

#[tokio::test]
async fn estimates_recorded_deepgram_variants() {
    let row = row("deepgram", "nova-3", Kind::Transcribe);
    let catalog = catalog(&row, reply!("deepgram--nova-3.json")).await;
    for (language, nanos) in [
        (Some("multi"), 7_800_000),
        (Some("en-AU"), 6_450_000),
        (None, 6_450_000),
    ] {
        let request = transcription(&row, language, false);
        assert_eq!(
            catalog
                .estimate(&row.engine, &request, Some(90_000))
                .unwrap(),
            Some(nanos)
        );
    }
}

#[tokio::test]
async fn estimates_recorded_assemblyai_variants() {
    let row = row("assemblyai", "assemblyai-stt-3-7", Kind::Transcribe);
    let catalog = catalog(&row, reply!("assemblyai--assemblyai-stt-3-7.json")).await;
    for (names, nanos) in [(true, 6_500_000), (false, 5_250_000)] {
        let request = transcription(&row, None, names);
        assert_eq!(
            catalog
                .estimate(&row.engine, &request, Some(90_000))
                .unwrap(),
            Some(nanos)
        );
    }
}

#[tokio::test]
async fn audio_of_unknown_length_has_no_estimate() {
    let row = row("deepgram", "nova-3", Kind::Transcribe);
    let catalog = catalog(&row, reply!("deepgram--nova-3.json")).await;
    let request = transcription(&row, None, false);
    assert_eq!(catalog.estimate(&row.engine, &request, None).unwrap(), None);
}

#[tokio::test]
async fn estimates_recorded_ideogram_area_and_quality_variants() {
    let row = row("ideogram", "ideogram-4-6", Kind::Image);
    let catalog = catalog(&row, reply!("ideogram--ideogram-4-6.json")).await;
    for (size, quality, nanos) in [
        ("1024x1024", Some("very_low"), Some(8_000_000)),
        ("1536x1024", Some("low"), Some(30_000_000)),
        ("2048x2048", Some("high"), Some(100_000_000)),
        ("2048x2080", Some("high"), Some(200_000_000)),
        ("auto", None, Some(60_000_000)),
        ("auto_2k", Some("very_low"), Some(8_000_000)),
        ("auto_4k", None, Some(120_000_000)),
        // The catalog prices no such pair.
        ("auto_4k", Some("very_low"), None),
    ] {
        let mut input = json!({"prompt":"a fern", "size":size});
        if let Some(quality) = quality {
            input["quality"] = json!(quality);
        }
        assert_eq!(
            catalog
                .estimate(&row.engine, &job(&row, input), None)
                .unwrap(),
            nanos
        );
    }
}

#[tokio::test]
async fn estimates_recorded_bria_flat_image_price() {
    let row = row("bria", "fibo-2", Kind::Image);
    let catalog = catalog(&row, reply!("bria--fibo-2.json")).await;
    for input in [
        json!({"prompt":"a fern", "aspect_ratio":"1:1"}),
        json!({"prompt":"a fern", "aspect_ratio":"5:1", "resolution":"1MP", "format":"image/jpeg"}),
    ] {
        assert_eq!(
            catalog
                .estimate(&row.engine, &job(&row, input), None)
                .unwrap(),
            Some(32_000_000)
        );
    }
}

#[tokio::test]
async fn estimates_recorded_single_unit_rates() {
    for (provider, model, reply, nanos) in [
        (
            "speechmatics",
            "enhanced",
            &reply!("speechmatics--enhanced.json")[..],
            18_750_000,
        ),
        (
            "revai",
            "machine",
            &reply!("revai--machine.json")[..],
            5_000_000,
        ),
    ] {
        let row = row(provider, model, Kind::Transcribe);
        let catalog = catalog(&row, reply).await;
        let request = transcription(&row, None, false);
        assert_eq!(
            catalog
                .estimate(&row.engine, &request, Some(90_000))
                .unwrap(),
            Some(nanos)
        );
    }
    for (provider, model, reply, nanos) in [
        (
            "murf",
            "falcon-2.1",
            &reply!("murf--falcon-2.1.json")[..],
            110_000,
        ),
        ("rime", "coda", &reply!("rime--coda.json")[..], 1_666_667),
    ] {
        let row = row(provider, model, Kind::Synthesize);
        let catalog = catalog(&row, reply).await;
        // Eleven characters (not twelve UTF-8 bytes) reserve two seconds on Rime.
        let request = job(
            &row,
            json!({"text":"éabcdefghij","voice":"fixture","format":"audio/mpeg"}),
        );
        assert_eq!(
            catalog.estimate(&row.engine, &request, None).unwrap(),
            Some(nanos)
        );
    }
}

#[tokio::test]
async fn estimates_recorded_fish_audio_utf8_bytes() {
    let row = row("fish-audio", "s3-pro", Kind::Synthesize);
    let catalog = catalog(&row, reply!("fish-audio--s3-pro.json")).await;
    let request = job(
        &row,
        json!({
            "text": " Café 🛰 ", "voice": row.engine.voices.as_ref().unwrap()[0], "format": "audio/wav",
        }),
    );
    // Twelve UTF-8 bytes at USD 15 per million bytes.
    assert_eq!(
        catalog.estimate(&row.engine, &request, None).unwrap(),
        Some(180_000)
    );
}

#[tokio::test]
async fn estimates_recorded_inworld_utf16_units() {
    let row = row("inworld", "inworld-tts-2", Kind::Synthesize);
    let catalog = catalog(&row, reply!("inworld--inworld-tts-2.json")).await;
    let request = job(
        &row,
        json!({
            "text": " Café 🛰 ", "voice": "Ashley", "format": "audio/mpeg",
        }),
    );
    // Nine UTF-16 code units at USD 25 per million units.
    assert_eq!(
        catalog.estimate(&row.engine, &request, None).unwrap(),
        Some(225_000)
    );
}

fn unit_prices(rates: &[(&str, u64)]) -> CatalogEntry {
    CatalogEntry {
        decommissioned: false,
        wire_api: None,
        price_states: Default::default(),
        pricing: colliculus_core::catalog::Pricing {
            usd: rates
                .iter()
                .map(|&(key, nanos)| {
                    (
                        key.into(),
                        Rate {
                            units: nanos,
                            exponent: 9,
                            per: 1,
                        },
                    )
                })
                .collect(),
            video_tokens_per_second: Default::default(),
        },
    }
}

#[tokio::test]
async fn estimates_recorded_bfl_resolution_and_quality_pairs() {
    let row = row("bfl", "flux-3.1-image", Kind::Image);
    let catalog = catalog(&row, reply!("bfl--flux-3.1-image.json")).await;
    for (resolution, quality, fast) in [
        ("1MP", 30_000_000, 15_000_000),
        ("2MP", 42_000_000, 24_000_000),
        ("4MP", 60_000_000, 40_000_000),
        ("8MP", 130_000_000, 66_000_000),
        ("12MP", 203_000_000, 89_000_000),
        ("16MP", 280_000_000, 110_000_000),
    ] {
        for (mode, nanos) in [("quality", quality), ("fast", fast)] {
            let request = job(
                &row,
                json!({
                    "prompt":"A marmot", "aspect_ratio":"9:21", "resolution":resolution, "quality":mode,
                }),
            );
            assert_eq!(
                catalog.estimate(&row.engine, &request, None).unwrap(),
                Some(nanos),
                "{resolution}/{mode}"
            );
        }
    }
    let default = job(&row, json!({"prompt":"A marmot", "aspect_ratio":"1:1"}));
    assert_eq!(
        catalog.estimate(&row.engine, &default, None).unwrap(),
        Some(30_000_000)
    );
}

#[tokio::test]
async fn estimates_recorded_recraft_raster_rate_without_selectors() {
    let row = row("recraft", "recraftv4_1", Kind::Image);
    let catalog = catalog(&row, reply!("recraft--recraftv4_1.json")).await;
    for input in [
        json!({"prompt":"A marmot", "size":"1344x768", "format":"image/png"}),
        json!({"prompt":"A marmot", "aspect_ratio":"16:9"}),
    ] {
        assert_eq!(
            catalog
                .estimate(&row.engine, &job(&row, input), None)
                .unwrap(),
            Some(35_000_000)
        );
    }
}

#[test]
fn unpriced_job_variant_does_not_use_another_variants_rate() {
    let row = row("deepgram", "nova-3", Kind::Transcribe);
    let request = transcription(&row, Some("multi"), false);
    let entry = unit_prices(&[("rate.input_audio.per_second.multilingual.off", 1_000)]);
    assert_eq!(
        estimate_job(&entry, &row.engine, &request, Some(2_000)),
        None
    );
}

#[test]
fn estimates_per_image_with_unordered_selectors() {
    let row = row("openai", "gpt-image-2.6-flare", Kind::Image);
    let request = job(&row, json!({"prompt":"a fox","size":"1536x1024"}));
    let entry = unit_prices(&[
        ("rate.output_image.per_image.resolution.1k", 3_000),
        (
            "rate.output_image.per_image.resolution.1k.quality.high",
            5_000,
        ),
    ]);
    // The catalog orders resolution before quality, unlike the selector map.
    let selectors = [
        ("quality".into(), "high".into()),
        ("resolution".into(), "1k".into()),
    ]
    .into();
    assert_eq!(
        estimate_job_with_selectors(&entry, &row.engine, &request, None, &selectors),
        Some(5_000)
    );
    assert_eq!(estimate_job(&entry, &row.engine, &request, None), None);
}

#[test]
fn estimates_video_seconds_and_whole_videos_by_unit() {
    let row = row("google", "gemini-omni-1.2-flash", Kind::Video);
    let request = job(
        &row,
        json!({"prompt":"a fox","duration_s":4,"resolution":"720p"}),
    );
    let entry = unit_prices(&[
        ("rate.output_video.per_second.audio.off", 3_000),
        ("rate.output_video.per_second.audio.on", 5_000),
        ("rate.output_video.per_video.resolution.480p", 6_000),
        ("rate.output_video.per_video.resolution.720p", 8_000),
    ]);
    for (name, value, nanos) in [("audio", "on", 20_000), ("resolution", "720p", 8_000)] {
        let selectors = [(name.into(), value.into())].into();
        assert_eq!(
            estimate_job_with_selectors(&entry, &row.engine, &request, None, &selectors),
            Some(nanos)
        );
    }
    assert_eq!(estimate_job(&entry, &row.engine, &request, None), None);
}

#[test]
fn estimates_flux_resolution_tiers_including_the_fractional_catalog_key() {
    let row = row("fal", "blackforestlabs/flux-3/text-to-image", Kind::Image);
    let rates = [
        ("rate.output_image.per_image.resolution.768sq", 41_000_000),
        ("rate.output_image.per_image.resolution.1k", 48_000_000),
        ("rate.output_image.per_image.resolution.1_5k", 70_000_000),
        ("rate.output_image.per_image.resolution.2k", 100_000_000),
        ("rate.output_image.per_image.resolution.4k", 607_000_000),
    ];
    assert_eq!(row.rate_keys, rates.map(|(key, _)| key));
    let entry = unit_prices(&rates);
    for (resolution, nanos) in [
        (None, 48_000_000),
        (Some("768sq"), 41_000_000),
        (Some("1k"), 48_000_000),
        (Some("1.5k"), 70_000_000),
        (Some("2k"), 100_000_000),
        (Some("4k"), 607_000_000),
    ] {
        let input = match resolution {
            Some(resolution) => {
                json!({"prompt":"a fern", "aspect_ratio":"2:1", "resolution":resolution})
            }
            None => json!({"prompt":"a fern", "aspect_ratio":"2:1"}),
        };
        assert_eq!(
            estimate_job(&entry, &row.engine, &job(&row, input), None),
            Some(nanos)
        );
    }
}

#[test]
fn estimates_kling_by_audio_and_duration() {
    let row = row(
        "fal",
        "fal-ai/kling-video/v3/pro/text-to-video",
        Kind::Video,
    );
    let rates = [
        ("rate.output_video.per_second.audio.off", 112_000_000),
        ("rate.output_video.per_second.audio.on", 168_000_000),
    ];
    assert_eq!(row.rate_keys, rates.map(|(key, _)| key));
    let entry = unit_prices(&rates);
    for (audio, nanos) in [
        (None, 560_000_000),
        (Some(false), 560_000_000),
        (Some(true), 840_000_000),
    ] {
        let input = match audio {
            Some(audio) => json!({"prompt":"a fern", "duration_s":5, "audio":audio}),
            None => json!({"prompt":"a fern", "duration_s":5}),
        };
        assert_eq!(
            estimate_job(&entry, &row.engine, &job(&row, input), None),
            Some(nanos)
        );
    }
}

#[test]
fn estimates_wan_by_resolution_not_duration() {
    let row = row("replicate", "wan-video/wan-2.2-t2v-fast", Kind::Video);
    let rates = [
        ("rate.output_video.per_video.resolution.480p", 50_000_000),
        ("rate.output_video.per_video.resolution.720p", 100_000_000),
    ];
    assert_eq!(row.rate_keys, rates.map(|(key, _)| key));
    let entry = unit_prices(&rates);
    for (input, nanos) in [
        (json!({"prompt":"a fern", "duration_s":5}), 50_000_000),
        (
            json!({"prompt":"a fern", "duration_s":7, "resolution":"720p"}),
            100_000_000,
        ),
    ] {
        assert_eq!(
            estimate_job(&entry, &row.engine, &job(&row, input), None),
            Some(nanos)
        );
    }
}

#[tokio::test]
async fn estimates_recorded_runway_seconds_without_selectors() {
    let row = row("runway", "gen4.5", Kind::Video);
    let catalog = catalog(&row, reply!("runway--gen4.5.json")).await;
    let request = job(
        &row,
        json!({"prompt":"a fern", "duration_s":5, "aspect_ratio":"9:16"}),
    );
    assert_eq!(
        catalog.estimate(&row.engine, &request, None).unwrap(),
        Some(600_000_000)
    );
}

#[tokio::test]
async fn estimates_recorded_ltx_seconds_at_literal_resolutions() {
    let row = row("ltx", "ltx-2-5-pro", Kind::Video);
    let catalog = catalog(&row, reply!("ltx--ltx-2-5-pro.json")).await;
    for (input, nanos) in [
        (
            json!({"prompt":"a fern", "duration_s":6, "aspect_ratio":"9:16"}),
            720_000_000,
        ),
        (
            json!({"prompt":"a fern", "duration_s":8, "resolution":"1080x1620"}),
            1_360_000_000,
        ),
        (
            json!({"prompt":"a fern", "duration_s":6, "resolution":"2160x1440"}),
            1_500_000_000,
        ),
        (
            json!({"prompt":"a fern", "duration_s":10, "resolution":"3840x2160", "audio":true}),
            3_900_000_000,
        ),
    ] {
        assert_eq!(
            catalog
                .estimate(&row.engine, &job(&row, input), None)
                .unwrap(),
            Some(nanos)
        );
    }
}
