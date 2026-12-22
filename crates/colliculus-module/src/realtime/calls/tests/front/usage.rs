use super::*;
use colliculus_engines::engine::realtime::{InputTokenDetails, TokenDetails, TokenUsage};
use cortexkit_role_media::usage::{Measure, MeasurementRole as Role, Source, Unit};

mod samples;

fn response(id: &str) -> CallUpdate {
    CallUpdate::ResponseDone {
        response_id: id.into(),
        usage: Some(Box::new(TokenUsage {
            input_tokens: Some("6".into()),
            output_tokens: Some("5".into()),
            input_token_details: Some(InputTokenDetails {
                tokens: TokenDetails {
                    text_tokens: Some("2".into()),
                    audio_tokens: Some("4".into()),
                    ..Default::default()
                },
                cached_tokens_details: Some(TokenDetails {
                    text_tokens: Some("2".into()),
                    audio_tokens: Some("1".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            output_token_details: Some(TokenDetails {
                text_tokens: Some("0".into()),
                audio_tokens: Some("5".into()),
                ..Default::default()
            }),
            ..Default::default()
        })),
    }
}

fn transcription(quantity: &str, unit: Unit, measure: Measure) -> CallUpdate {
    CallUpdate::TranscriptionUsage(vec![cortexkit_role_media::usage::Measurement::new(
        Role::InputAudio,
        unit,
        quantity.into(),
        measure,
        Source::VendorReply,
    )])
}

fn row(f: &FrontFixture) -> Record {
    f.f.calls
        .store
        .call("reader", "invented-call")
        .unwrap()
        .unwrap()
}

fn entries(f: &FrontFixture) -> Vec<UsageRecord> {
    let store = f.f.calls.inputs.store.lock().unwrap();
    let mut query = store
        .connection()
        .prepare("SELECT bytes FROM usage_entries ORDER BY seq")
        .unwrap();
    query
        .query_map([], |row| row.get::<_, Vec<u8>>(0))
        .unwrap()
        .map(|row| serde_json::from_slice(&row.unwrap()).unwrap())
        .collect()
}

#[tokio::test(start_paused = true)]
async fn configured_transcription_model_controls_price_session_and_usage() {
    let f = FrontFixture::with_transcription_model(None, "invented-transcription-model");
    let error = f.token("reader", f.request()).await.unwrap_err();
    assert_eq!(error.detail.members["reason"], "no_catalog");
    assert!(f.runner.calls().is_empty());
    apply(
        &f.f.calls.inputs.store.lock().unwrap(),
        "openai",
        "invented-transcription-model",
        &CatalogAnswer {
            trust_id: None,
            resolved_at_ms: Some(0),
            value: CatalogValue::Entry(CatalogEntry {
                pricing: Default::default(),
                decommissioned: false,
                wire_api: Some("https://127.0.0.1/v1".into()),
                price_states: [("rate.input_audio.per_second".into(), "priced".into())].into(),
            }),
        },
    )
    .unwrap();
    let updates = f.attach_runtime().await;
    {
        let sessions = f.adapter.sessions.lock().unwrap();
        let SessionConfig::VoiceFront(config) = &sessions[0] else {
            panic!("voice config expected")
        };
        assert_eq!(config.transcription_model, "invented-transcription-model");
    }
    updates.send(response("first")).unwrap();
    updates.send(response("second")).unwrap();
    updates
        .send(transcription("1.25", Unit::Second, Measure::Billed))
        .unwrap();
    updates
        .send(transcription("2.003", Unit::Second, Measure::Billed))
        .unwrap();
    runtime::until(|| {
        row(&f)
            .transcription_usage
            .as_ref()
            .is_some_and(|usage| usage.measurements[0].quantity == "3.253")
    })
    .await;
    f.end_runtime().await;
    let entries = entries(&f);
    assert_eq!(entries.len(), 2);
    let token = entries
        .iter()
        .find(|r| r.model == "gpt-realtime-2.1")
        .unwrap();
    let companion = entries
        .iter()
        .find(|r| r.model == "invented-transcription-model")
        .unwrap();
    assert_eq!(
        token
            .measurements
            .iter()
            .map(|m| (m.role.clone(), m.quantity.as_str()))
            .collect::<Vec<_>>(),
        vec![
            (Role::Input, "0"),
            (Role::InputAudio, "6"),
            (Role::CacheRead, "4"),
            (Role::CachedInputAudio, "2"),
            (Role::Output, "0"),
            (Role::OutputAudio, "10")
        ]
    );
    assert!(token
        .measurements
        .iter()
        .all(|m| m.measure == Measure::Billed
            && m.source == Source::VendorReply
            && m.unit == Unit::Token));
    assert_eq!(companion.measurements[0].quantity, "3.253");
    assert_ne!(token.record_id, companion.record_id);
    assert_eq!(token.decision_id, companion.decision_id);
    assert_eq!(token.credential_ref, companion.credential_ref);
    assert_eq!(token.principal, companion.principal);
    assert_eq!(token.call_id, companion.call_id);
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn empty_zero_and_token_transcription_reports_keep_only_empty_routed_record() {
    let f = FrontFixture::new();
    let updates = f.attach_runtime().await;
    updates
        .send(transcription("0.000", Unit::Second, Measure::Billed))
        .unwrap();
    updates
        .send(transcription("12", Unit::Token, Measure::Observed))
        .unwrap();
    runtime::turns().await;
    assert!(row(&f).transcription_usage.is_none());
    f.end_runtime().await;
    let entries = entries(&f);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].model, "gpt-realtime-2.1");
    assert!(entries[0].measurements.is_empty());
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn same_call_id_under_two_principals_has_stable_distinct_record_ids() {
    let f = FrontFixture::new();
    let mut attaches = vec![];
    for principal in ["reader", "other-reader"] {
        let token = f.token(principal, f.request()).await.unwrap();
        let request = CallStartedRequest::new(
            f.request().call_id,
            token.token_ref,
            format!("vendor-{principal}"),
        );
        let answer = f.f.calls.started(principal, request.clone()).await.unwrap();
        attaches.push((principal, request, answer));
    }
    for (principal, request, answer) in attaches {
        f.f.calls
            .ended(principal, CallEndedRequest::new(request.call_id.clone()))
            .await
            .unwrap();
        assert_eq!(f.f.calls.started(principal, request).await.unwrap(), answer);
    }
    let before = entries(&f);
    assert_eq!(before.len(), 2);
    assert_ne!(before[0].principal, before[1].principal);
    assert_ne!(before[0].record_id, before[1].record_id);
    f.f.calls.store.recover(100).unwrap();
    f.f.calls.store.recover(200).unwrap();
    assert_eq!(entries(&f), before);
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn missing_details_degrade_each_side_independently_without_duplicate_dimensions() {
    for (degrade_input, degrade_output) in [(true, false), (false, true), (true, true)] {
        let f = FrontFixture::new();
        let updates = f.attach_runtime().await;
        updates.send(response("detailed-first")).unwrap();
        let mut ambiguous = response("ambiguous");
        if let CallUpdate::ResponseDone {
            usage: Some(report),
            ..
        } = &mut ambiguous
        {
            if degrade_input {
                report.input_token_details = None;
            }
            if degrade_output {
                report.output_token_details = None;
            }
            report.totals_without_details = true;
        }
        updates.send(ambiguous).unwrap();
        updates.send(response("detailed-last")).unwrap();
        runtime::until(|| row(&f).response_totals.input.total.as_deref() == Some("18")).await;
        f.end_runtime().await;
        let records = entries(&f);
        assert_eq!(records.len(), 1);
        let measurements = &records[0].measurements;
        for (index, measurement) in measurements.iter().enumerate() {
            assert!(measurements[..index]
                .iter()
                .all(|prior| prior.role != measurement.role || prior.unit != measurement.unit));
            assert_eq!(measurement.source, Source::VendorReply);
        }
        let expected: Vec<_> = if degrade_input {
            vec![(Role::Input, "18", Measure::Observed)]
        } else {
            vec![
                (Role::Input, "0", Measure::Billed),
                (Role::InputAudio, "9", Measure::Billed),
                (Role::CacheRead, "6", Measure::Billed),
                (Role::CachedInputAudio, "3", Measure::Billed),
            ]
        }
        .into_iter()
        .chain(if degrade_output {
            vec![(Role::Output, "15", Measure::Observed)]
        } else {
            vec![
                (Role::Output, "0", Measure::Billed),
                (Role::OutputAudio, "15", Measure::Billed),
            ]
        })
        .collect();
        assert_eq!(measurements.len(), expected.len());
        for (role, quantity, measure) in expected {
            assert!(measurements.iter().any(|m| m.role == role
                && m.quantity == quantity
                && m.measure == measure
                && m.unit == Unit::Token));
        }
        f.f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn final_response_usage_is_recorded_only_inside_five_second_read() {
    for delay in [3, 6] {
        let f = FrontFixture::new();
        let updates = f.attach_runtime().await;
        updates
            .send(CallUpdate::ResponseCreated {
                response_id: "final".into(),
            })
            .unwrap();
        runtime::turns().await;
        let live =
            f.f.calls
                .live
                .lock()
                .unwrap()
                .get(&("reader".into(), f.request().call_id))
                .unwrap()
                .clone();
        let calls = f.f.calls.clone();
        let ending = tokio::spawn(async move {
            calls
                .ended("reader", CallEndedRequest::new("invented-call".into()))
                .await
        });
        runtime::until(|| live.closing.load(Ordering::SeqCst)).await;
        assert!(!ending.is_finished());
        tokio::time::advance(Duration::from_secs(delay)).await;
        runtime::turns().await;
        if delay == 3 {
            updates.send(response("final")).unwrap();
        } else {
            assert!(
                updates.send(response("final")).is_err(),
                "socket must be dropped after five seconds"
            );
        }
        ending.await.unwrap().unwrap();
        let records = entries(&f);
        assert_eq!(records.len(), 1);
        assert_eq!(
            records[0].measurements.len(),
            if delay == 3 { 6 } else { 0 }
        );
        f.f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn degraded_side_with_any_missing_total_is_omitted_not_partially_summed() {
    for (input, missing_first) in [(true, true), (true, false), (false, true), (false, false)] {
        let f = FrontFixture::new();
        let updates = f.attach_runtime().await;
        let mut incomplete = response("incomplete");
        if let CallUpdate::ResponseDone {
            usage: Some(report),
            ..
        } = &mut incomplete
        {
            if input {
                report.input_tokens = None;
            } else {
                report.output_tokens = None;
            }
        }
        let mut ambiguous = response("ambiguous");
        if let CallUpdate::ResponseDone {
            usage: Some(report),
            ..
        } = &mut ambiguous
        {
            if input {
                report.input_token_details = None;
            } else {
                report.output_token_details = None;
            }
        }
        let reports = if missing_first {
            [incomplete, ambiguous]
        } else {
            [ambiguous, incomplete]
        };
        for report in reports {
            updates.send(report).unwrap();
        }
        runtime::until(|| {
            let row = row(&f);
            if input {
                row.response_totals.input.missing_total && row.response_totals.input.degraded
            } else {
                row.response_totals.output.missing_total && row.response_totals.output.degraded
            }
        })
        .await;
        f.end_runtime().await;
        let records = entries(&f);
        let actual: Vec<_> = records[0]
            .measurements
            .iter()
            .map(|m| m.role.clone())
            .collect();
        assert_eq!(
            actual,
            if input {
                vec![Role::Output, Role::OutputAudio]
            } else {
                vec![
                    Role::Input,
                    Role::InputAudio,
                    Role::CacheRead,
                    Role::CachedInputAudio,
                ]
            }
        );
        assert!(records[0]
            .measurements
            .iter()
            .all(|m| m.measure == Measure::Billed));
        f.f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn ambiguous_cached_total_degrades_the_whole_input_side_without_repricing_audio() {
    let f = FrontFixture::new();
    let updates = f.attach_runtime().await;
    updates.send(response("detailed-first")).unwrap();
    let mut ambiguous = response("ambiguous-cache");
    if let CallUpdate::ResponseDone {
        usage: Some(report),
        ..
    } = &mut ambiguous
    {
        let input = report.input_token_details.as_mut().unwrap();
        input.cached_tokens_details = None;
        input.cached_tokens = Some("5".into());
    }
    updates.send(ambiguous).unwrap();
    updates.send(response("detailed-last")).unwrap();
    runtime::until(|| row(&f).response_totals.input.total.as_deref() == Some("18")).await;
    f.end_runtime().await;
    let records = entries(&f);
    assert_eq!(records.len(), 1);
    assert_eq!(
        records[0]
            .measurements
            .iter()
            .map(|m| (m.role.clone(), m.quantity.as_str(), m.measure))
            .collect::<Vec<_>>(),
        vec![
            (Role::Output, "0", Measure::Billed),
            (Role::OutputAudio, "15", Measure::Billed),
            (Role::Input, "18", Measure::Observed)
        ]
    );
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn contradictory_cached_counts_degrade_input_and_missing_totals_stay_omitted() {
    for missing_total in [false, true] {
        let f = FrontFixture::new();
        let updates = f.attach_runtime().await;
        updates.send(response("detailed-first")).unwrap();
        let mut contradiction = response("contradictory-cache");
        if let CallUpdate::ResponseDone {
            usage: Some(report),
            ..
        } = &mut contradiction
        {
            report
                .input_token_details
                .as_mut()
                .unwrap()
                .cached_tokens_details
                .as_mut()
                .unwrap()
                .audio_tokens = Some("5".into());
            if missing_total {
                report.input_tokens = None;
            }
        }
        updates.send(contradiction).unwrap();
        runtime::until(|| row(&f).response_totals.output.total.as_deref() == Some("10")).await;
        f.end_runtime().await;
        let records = entries(&f);
        let expected = if missing_total {
            vec![
                (Role::Output, "0", Measure::Billed),
                (Role::OutputAudio, "10", Measure::Billed),
            ]
        } else {
            vec![
                (Role::Output, "0", Measure::Billed),
                (Role::OutputAudio, "10", Measure::Billed),
                (Role::Input, "12", Measure::Observed),
            ]
        };
        assert_eq!(
            records[0]
                .measurements
                .iter()
                .map(|m| (m.role.clone(), m.quantity.as_str(), m.measure))
                .collect::<Vec<_>>(),
            expected
        );
        f.f.calls.shutdown().await;
    }
}
