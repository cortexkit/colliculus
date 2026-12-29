use super::*;

const RESTART: &str =
    "Voice and Media restarted during the call, so the last seconds may be missing.";

fn sql(f: &LiveFixture, statement: &str) {
    f.calls
        .inputs
        .store
        .lock()
        .unwrap()
        .connection()
        .execute_batch(statement)
        .unwrap();
}

fn raw_row(f: &LiveFixture) -> Vec<u8> {
    f.calls
        .inputs
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row(
            "SELECT body FROM realtime_records WHERE principal = ?1 AND work_id = ?2",
            [PRINCIPAL, CALL],
            |r| r.get(0),
        )
        .unwrap()
}

fn row_contains(f: &LiveFixture, words: &str) -> bool {
    raw_row(f)
        .windows(words.len())
        .any(|bytes| bytes == words.as_bytes())
}

/// Drop the connection tasks and the module, not the database or its peers.
async fn restart(f: &mut LiveFixture) {
    f.calls.shutdown().await;
    let inputs = &f.calls.inputs;
    let mut calls = Calls::new(StreamInputs {
        store: inputs.store.clone(),
        clock: inputs.clock.clone(),
        routing: inputs.routing.clone(),
        vault: inputs.vault.clone(),
        catalog: inputs.catalog.clone(),
        declared: inputs.declared.clone(),
        rows: inputs.rows.clone(),
        config: inputs.config.clone(),
    })
    .unwrap()
    .with_voice_front(f.calls.front.clone())
    .with_budget(f.budget.client());
    *calls.openai_live_adapter.get_mut().unwrap() = Some(f.vendor.clone());
    f.calls = Arc::new(calls);
    f.calls.recover().await.unwrap();
}

async fn check_recovery(restart_during_delivery: bool, replay_deltas: bool) {
    let mut f = joined().await;
    f.runner.script(
        "session.fork_ask",
        vec![
            answer("The switch is blue."),
            answer("NEEDS_FONSO"),
            answer("NEEDS_FONSO"),
        ],
    );
    f.runner.script(
        "session.send",
        vec![
            receipt("active"),
            receipt("pending"),
            receipt(if restart_during_delivery {
                "pending"
            } else {
                "active"
            }),
        ],
    );
    heard(&f, "what color is the switch", 0, 900);
    delegation(&f, "invented-quick", 900);
    until(|| sent(&f).contains(&commentary("invented-quick", "The switch is blue."))).await;
    voice_said(&f, "The switch is blue.", 1_000, 1_500);
    heard(&f, "restart the orchard build", 2_000, 2_900);
    delegation(&f, "invented-arrived", 2_900);
    until(|| {
        sent(&f).contains(&thinking(
            Some("invented-arrived"),
            "Passed on to Aster. Not done yet.",
        ))
    })
    .await;
    voice_said(&f, "I passed that on.", 3_000, 3_500);
    heard(&f, "review the release tree", 4_000, 4_900);
    delegation(&f, "invented-pending", 4_900);
    until(|| {
        sent(&f).contains(&thinking(
            Some("invented-pending"),
            "Passed on to Aster. Not done yet.",
        ))
    })
    .await;
    assert!(row_contains(&f, "review the release tree"));
    assert!(!f.record().unwrap().terminal);
    assert_eq!(closes(&f), 0);

    f.advance(TTL + 1);
    *f.vendor.close_usage.lock().unwrap() = final_usage("20");
    f.vendor.quiet_close.store(replay_deltas, Ordering::SeqCst);
    restart(&mut f).await;
    until(|| closes(&f) == 1).await;
    if replay_deltas {
        voice_said(&f, "The switch is blue.", 1_000, 1_500);
        heard(&f, "review the release tree", 4_000, 4_900);
        // This is newer than the stored voice delta but older than the last
        // person delta. The two speakers have separate replay cutoffs.
        voice_said(&f, "One last thing.", 3_900, 4_500);
        vendor_closed(&f, "close_requested", final_usage("20"));
    }
    let answer = spawn_end(&f, Some(3_000)).await.unwrap();
    assert_eq!(answer.failure.as_ref().unwrap().code, "module_restarted");
    assert_eq!(audio_seconds(&f), ("20".into(), false));
    assert_eq!(camera_seconds(&f).as_deref(), Some("3"));
    until(|| transcripts(&f).len() == 1).await;
    let first = transcripts(&f).pop().unwrap();
    let text = first["prompt"].as_str().unwrap();
    assert!(text.starts_with(RESTART));
    for (line, mark) in [
        ("what color is the switch", "not passed"),
        ("restart the orchard build", "passed"),
        ("review the release tree", "not confirmed"),
    ] {
        assert_eq!(
            text.matches(&format!("> the person [{mark}]: {line}\n"))
                .count(),
            1
        );
    }
    let mut expected = vec![
        json!({"who":"person", "text":"what color is the switch"}),
        json!({"who":"fonso", "text":"The switch is blue."}),
        json!({"who":"person", "text":"restart the orchard build"}),
        json!({"who":"fonso", "text":"I passed that on."}),
        json!({"who":"person", "text":"review the release tree"}),
    ];
    if replay_deltas {
        expected.push(json!({"who":"fonso", "text":"One last thing."}));
        assert_eq!(text.matches("> voice front: One last thing.\n").count(), 1);
    }
    let (card_id, card) = cards(&f).pop().unwrap();
    assert_eq!(card_id, first["send_id"]);
    assert_eq!(card["lines"], json!(expected));
    assert_eq!(card["omitted_lines"], 0);
    assert_eq!(
        card["passed_on"],
        json!([
            hand_off_send_id(CALL, PRINCIPAL, 1),
            hand_off_send_id(CALL, PRINCIPAL, 2)
        ])
    );
    let record = f.record().unwrap();
    assert!(record.terminal && live(&record).transcript.is_none());

    if restart_during_delivery {
        assert!(row_contains(&f, "review the release tree"));
        assert!(record.end_message.is_some());
        assert!(leases(&f).iter().all(|(event, _)| *event != "end"));
        f.runner
            .script("session.send_status", vec![receipt("active")]);
        restart(&mut f).await;
        until(|| !f.record().unwrap().cleanup_pending).await;
        let asked = runner_params(&f, "session.send_status");
        assert_eq!(asked.last().unwrap()["send_id"], first["send_id"]);
        assert_eq!(cards(&f).last().unwrap(), &(card_id, card));
    }
    f.torn_down().await;
    assert_eq!(f.vendor.joins.load(Ordering::SeqCst), 2);
    assert_eq!(transcripts(&f), [first]);
    assert_eq!(leases(&f), [("grant", CALL.into()), ("end", CALL.into())]);
    assert_eq!(f.usage().len(), 1);
    for words in [
        "what color is the switch",
        "restart the orchard build",
        "review the release tree",
        "The switch is blue.",
        "One last thing.",
    ] {
        assert!(!row_contains(&f, words));
    }
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn openai_live_checkpoint_recovers_lines_marks_and_card_then_deletes_the_words() {
    check_recovery(false, false).await;
}

#[tokio::test(start_paused = true)]
async fn openai_live_checkpoint_survives_a_second_restart_with_the_same_send_id() {
    check_recovery(true, false).await;
}

#[tokio::test(start_paused = true)]
async fn openai_live_checkpoint_filters_replayed_deltas_per_speaker() {
    check_recovery(false, true).await;
}

fn scalar(f: &LiveFixture, statement: &str) -> i64 {
    f.calls
        .inputs
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row(statement, [], |r| r.get(0))
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn openai_live_checkpoint_throttles_speech_and_flushes_the_tail_once() {
    let mut f = joined().await;
    sql(
        &f,
        "CREATE TEMP TABLE checkpoint_writes (one INT);
        CREATE TEMP TRIGGER count_checkpoint AFTER UPDATE OF body ON realtime_records
        WHEN json_extract(NEW.body, '$.work.OpenaiLive.transcript') IS NOT NULL
        BEGIN INSERT INTO checkpoint_writes VALUES (1); END;",
    );
    let count = |f| scalar(f, "SELECT count(*) FROM checkpoint_writes");
    let start = tokio::time::Instant::now();
    heard(&f, "leave", 0, 400);
    until(|| count(&f) == 1).await;
    heard(&f, " the trail", 400, 900);
    tokio::time::sleep_until(start + Duration::from_secs(1)).await;
    heard(&f, " open", 900, 1_300);
    tokio::time::sleep_until(start + Duration::from_secs(2)).await;
    assert_eq!(count(&f), 1);
    assert!(!row_contains(&f, "leave the trail open"));

    // Nothing else is said. The dirty line gets one trailing write.
    until(|| count(&f) == 2).await;
    assert!(row_contains(&f, "leave the trail open"));
    tokio::time::advance(Duration::from_secs(15)).await;
    tokio::task::yield_now().await;
    assert_eq!(count(&f), 2);

    f.runner.script("session.send", vec![receipt("active")]);
    restart(&mut f).await;
    until(|| closes(&f) == 1).await;
    spawn_end(&f, None).await.unwrap();
    until(|| transcripts(&f).len() == 1).await;
    assert!(transcripts(&f)[0]["prompt"]
        .as_str()
        .unwrap()
        .contains("leave the trail open"));
    f.torn_down().await;
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn openai_live_checkpoint_retries_all_words_after_a_failed_write() {
    let f = joined().await;
    sql(&f, "CREATE TEMP TABLE failed_writes (one INT);
        CREATE TEMP TRIGGER reject_first_checkpoint BEFORE UPDATE OF body ON realtime_records
        WHEN json_extract(NEW.body, '$.work.OpenaiLive.transcript.lines[0].text') = 'invented cedars'
        BEGIN INSERT INTO failed_writes VALUES (1); SELECT RAISE(FAIL, 'invented failure'); END;");
    // SQLite counts completed statements in triggers even if the outer
    // transaction rolls back. Wait for the failed write, not just for speech.
    let changes = scalar(&f, "SELECT total_changes()");
    heard(&f, "invented cedars", 0, 400);
    until(|| scalar(&f, "SELECT total_changes()") > changes).await;
    assert!(!row_contains(&f, "invented cedars"));
    assert_eq!(scalar(&f, "SELECT count(*) FROM failed_writes"), 0);
    assert!(!f.record().unwrap().terminal);
    assert_eq!(closes(&f), 0);
    heard(&f, " and maples", 400, 900);
    until(|| row_contains(&f, "invented cedars and maples")).await;
    assert!(!f.record().unwrap().terminal);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn openai_live_checkpoint_writes_a_speaker_change_without_waiting() {
    let f = joined().await;
    heard(&f, "which path", 0, 400);
    until(|| row_contains(&f, "which path")).await;
    heard(&f, " is open", 400, 900);
    voice_said(&f, "The eastern path.", 950, 1_200);
    tokio::time::timeout(
        Duration::from_secs(1),
        until(|| row_contains(&f, "The eastern path.")),
    )
    .await
    .unwrap();
    assert!(row_contains(&f, "which path is open"));
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn openai_live_checkpoint_refuses_to_send_an_unrecorded_handoff() {
    let f = joined().await;
    f.runner
        .script("session.fork_ask", vec![answer("NEEDS_FONSO")]);
    f.runner.script("session.send", vec![receipt("active")]);
    sql(&f, "CREATE TEMP TRIGGER fail_before_handoff BEFORE UPDATE OF body ON realtime_records
        WHEN json_extract(NEW.body, '$.work.OpenaiLive.transcript.marks.inventedrequest') = 'not_confirmed'
        BEGIN SELECT RAISE(FAIL, 'invented failure'); END;");
    heard(&f, "open the orchard gate", 0, 900);
    delegation(&f, "inventedrequest", 900);
    until(|| closes(&f) == 1).await;
    let ended = spawn_end(&f, None).await.unwrap();
    assert_eq!(ended.failure.unwrap().code, "storage_unavailable");
    until(|| transcripts(&f).len() == 1).await;
    assert_eq!(runner_params(&f, "session.send").len(), 1);
    assert!(transcripts(&f)[0]["prompt"]
        .as_str()
        .unwrap()
        .contains("the person [not passed]: open the orchard gate"));
    f.torn_down().await;
    f.calls.shutdown().await;
}
