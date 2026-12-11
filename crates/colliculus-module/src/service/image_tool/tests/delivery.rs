use super::super::{
    artifacts::{Artifacts, INLINE_MAX, STORAGE_BUDGET},
    release::REPLY_BODY_MAX,
};
use super::*;
use cortexkit_role_media::jobs::ResultRequest;
use cortexkit_role_tool_provider::result::{self, ToolResult};

const FIRST: &str = "art_0000000000000001";
const SECOND: &str = "art_0000000000000002";

fn pinned(name: &str) -> Value {
    let bytes = match name {
        "inline" => include_bytes!("../../../../test-vectors/image-tool-peer-contracts/prefrontal/create-inline.json").as_slice(),
        "stream" => include_bytes!("../../../../test-vectors/image-tool-peer-contracts/prefrontal/create-stream.json").as_slice(),
        "append" => include_bytes!("../../../../test-vectors/image-tool-peer-contracts/prefrontal/append.json").as_slice(),
        "seal" => include_bytes!("../../../../test-vectors/image-tool-peer-contracts/prefrontal/seal.json").as_slice(),
        "not-head" => include_bytes!("../../../../test-vectors/image-tool-peer-contracts/prefrontal/refused-non-head-agent.json").as_slice(),
        _ => panic!("no vector named {name}"),
    };
    serde_json::from_slice(bytes).unwrap()
}

fn success(id: &str) -> Value {
    let mut reply = pinned("inline")["reply"].clone();
    reply["result"]["artifact_id"] = id.into();
    reply
}

fn streaming(id: &str, chunk: usize) -> Value {
    json!({"result":{"artifact_id":id,"chunk_bytes":chunk}})
}

fn fixture(local: bool, limit: usize) -> Fixture {
    Fixture::new(local, Config::default()).with_image_delivery(limit)
}

fn add_output(f: &Fixture, output: JobOutput) {
    f.runner
        .script
        .lock()
        .unwrap()
        .push_back((Some(Duration::ZERO), Ok(output), None));
}

fn result_text(reply: &Value) -> &str {
    result::validate(&serde_json::from_value::<ToolResult>(reply.clone()).unwrap()).unwrap();
    reply["content"][0]["text"].as_str().unwrap()
}

fn check_attached(reply: &Value, bytes: &[u8]) {
    let part = &reply["content"][1];
    assert_eq!(part["type"], "image");
    assert_eq!(part["mimeType"], "image/png");
    assert_eq!(part["width"], 1);
    assert_eq!(part["height"], 1);
    assert_eq!(
        STANDARD.decode(part["data"].as_str().unwrap()).unwrap(),
        bytes
    );
}

#[tokio::test(start_paused = true)]
async fn inline_delivery_uses_the_pinned_create_request_on_the_head_scope() {
    let f = fixture(false, REPLY_BODY_MAX);
    f.wire
        .set("artifact.create", [Answer::Json(success(FIRST))]);
    let head = scope(false);
    let reply = f
        .invoke(
            Some(&head),
            json!({"prompt":"A pixel", "title":"pixel.png"}),
        )
        .await
        .unwrap();
    assert_eq!(
        f.wire.calls("open/prefrontal"),
        [json!({"owner":head.owner,"ref":head.scope_ref,"scope_epoch":head.scope_epoch})]
    );
    assert_eq!(
        f.wire.calls("artifact.create"),
        [pinned("inline")["request"]["params"].clone()]
    );
    assert_eq!(f.wire.count("close/prefrontal"), 1);
    assert_eq!(
        result_text(&reply),
        format!("image 1: image/png 1×1, 69 bytes; artifact {FIRST}, pixel.png (attached)")
    );
    check_attached(&reply, &pixel());
}

#[tokio::test(start_paused = true)]
async fn stream_adapter_matches_each_pinned_envelope() {
    let f = fixture(false, REPLY_BODY_MAX);
    let mut create = pinned("stream");
    let mut append = pinned("append");
    let mut seal = pinned("seal");
    for sample in [&mut create, &mut seal] {
        sample["reply"]["result"]["artifact_id"] = FIRST.into();
    }
    for sample in [&mut append, &mut seal] {
        sample["request"]["params"]["artifact_id"] = FIRST.into();
    }
    for sample in [&create, &append, &seal] {
        let method = match sample["request"]["method"].as_str().unwrap() {
            "artifact.create" => "artifact.create",
            "artifact.append" => "artifact.append",
            _ => "artifact.seal",
        };
        f.wire.set(method, [Answer::Json(sample["reply"].clone())]);
    }
    let route = Route {
        wire: f.wire.clone(),
        module: "prefrontal".into(),
        local: false,
    };
    let bytes = STANDARD
        .decode(append["request"]["params"]["bytes_b64"].as_str().unwrap())
        .unwrap();
    // The pinned sample is a short final chunk, so force streaming for it.
    let id = Artifacts::new(&route, Instant::now() + STORAGE_BUDGET, &never())
        .with_inline_max(0)
        .store("tiles.png", "image/png", &bytes)
        .await
        .unwrap();
    assert_eq!(id, FIRST);
    for sample in [&create, &append, &seal] {
        assert_eq!(
            f.wire.calls(sample["request"]["method"].as_str().unwrap()),
            [sample["request"]["params"].clone()]
        );
    }
}

#[tokio::test(start_paused = true)]
async fn streamed_output_resolves_to_image_bytes_at_create_and_append() {
    let f = fixture(false, 1024);
    let bytes = padded_pixel(INLINE_MAX + 32);
    add_output(&f, image_output(&bytes));
    let chunk = 47_613;
    f.wire
        .set("artifact.create", [Answer::Json(streaming(FIRST, chunk))]);
    f.wire.set(
        "artifact.seal",
        [Answer::Json(
            json!({"result":{"artifact_id":FIRST,"sealed":true}}),
        )],
    );
    let reply = f.invoke(Some(&scope(false)), params()).await.unwrap();
    assert_eq!(
        f.wire.calls("artifact.create"),
        [json!({"kind":"file","title":"A red fox","mime":"image/png","size":bytes.len()})]
    );
    let appends = f.wire.calls("artifact.append");
    assert_eq!(appends.len(), bytes.len().div_ceil(chunk));
    for (index, call) in appends.iter().enumerate() {
        let offset = index * chunk;
        assert_eq!(call["artifact_id"], FIRST);
        assert_eq!(call["offset"], offset);
        assert_eq!(
            STANDARD
                .decode(call["bytes_b64"].as_str().unwrap())
                .unwrap(),
            bytes[offset..(offset + chunk).min(bytes.len())]
        );
    }
    assert_eq!(
        f.wire.calls("artifact.seal"),
        [json!({"artifact_id": FIRST})]
    );
    assert!(result_text(&reply).contains("artifact only"));
}

#[tokio::test(start_paused = true)]
async fn live_head_refusal_switches_only_remaining_images_to_reply_delivery() {
    for previous in [0, 1] {
        let f = fixture(false, REPLY_BODY_MAX);
        let refused = Answer::Refusal(pinned("not-head")["reply"].clone());
        let mut creates = Vec::new();
        if previous != 0 {
            creates.push(Answer::Json(success(FIRST)));
        }
        creates.push(refused);
        f.wire.set("artifact.create", creates);
        let reply = f
            .invoke(Some(&scope(false)), json!({"prompt":"fox","count":3}))
            .await
            .unwrap();
        assert_eq!(f.wire.count("artifact.create"), previous + 1);
        assert_eq!(reply["content"].as_array().unwrap().len(), 4);
        let text = result_text(&reply);
        assert_eq!(text.contains(FIRST), previous != 0);
        assert!(text.contains("isn't a live head"));
        assert!(text.contains("image 3: image/png 1×1, 69 bytes"));
    }
}

#[tokio::test(start_paused = true)]
async fn worker_reply_too_large_controls_error_precedence_and_spend() {
    for local in [false, true] {
        let f = fixture(local, 512);
        f.runner.script.lock().unwrap().push_back((
            Some(Duration::ZERO),
            Err(failure("vendor_refused")),
            None,
        ));
        add_output(&f, image_output(&padded_pixel(4096)));
        let err = f
            .invoke(Some(&scope(true)), json!({"prompt":"fox","count":2}))
            .await
            .unwrap_err();
        assert_eq!(err.code, "reply_too_large");
        assert_eq!(image_codes(&err), ["vendor_refused", "reply_too_large"]);
        let detail = err.detail.unwrap();
        assert_eq!(detail["retryable"], false);
        assert_eq!(
            detail.get("billed_images"),
            (!local).then_some(json!(1)).as_ref()
        );
        assert_eq!(f.wire.count("open/prefrontal"), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn oversized_first_image_does_not_displace_a_later_small_one() {
    for worker in [false, true] {
        let f = fixture(false, 512);
        f.wire.set(
            "artifact.create",
            [Answer::Json(success(FIRST)), Answer::Json(success(SECOND))],
        );
        add_output(&f, image_output(&padded_pixel(4096)));
        let reply = f
            .invoke(
                Some(&scope(worker)),
                json!({"prompt":"fox","count":2, "title":"a\tb\n"}),
            )
            .await
            .unwrap();
        assert_eq!(reply["content"].as_array().unwrap().len(), 2);
        check_attached(&reply, &pixel());
        let text = result_text(&reply);
        if worker {
            assert!(text.contains("Worker runs don't keep artifacts"));
            assert!(text.contains("image 1: reply_too_large"));
            assert_eq!(f.wire.count("open/prefrontal"), 0);
        } else {
            let first = format!("artifact {FIRST}, a b (artifact only)");
            let second = format!("artifact {SECOND}, a b (2) (attached)");
            assert!(text.find(&first).unwrap() < text.find(&second).unwrap());
            assert!(!text.contains("reply_too_large"));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn cancel_during_second_append_waits_for_the_answer_without_starting_more_writes() {
    let f = fixture(false, REPLY_BODY_MAX);
    add_output(&f, output());
    add_output(&f, image_output(&padded_pixel(INLINE_MAX + 32)));
    f.wire.set(
        "artifact.create",
        [
            Answer::Json(success(FIRST)),
            Answer::Json(streaming(SECOND, 47_613)),
        ],
    );
    let (answer, append) = oneshot::channel();
    f.wire.set("artifact.append", [Answer::Wait(append)]);
    let (stop, cancelled) = oneshot::channel();
    let task = f.launch(
        scope(false),
        json!({"prompt":"fox","count":3}),
        Cancel::new(async {
            let _ = cancelled.await;
        }),
    );
    f.wire.wait("artifact.append", 1).await;
    stop.send(()).unwrap();
    tokio::task::yield_now().await;
    assert!(!task.is_finished());
    assert_eq!(f.wire.count("close/prefrontal"), 0);
    answer
        .send(json!({"result":{"landed_offset":0,"landed_count":1}}))
        .unwrap();
    assert_eq!(task.await.unwrap().unwrap_err().code, "timed_out");
    assert_eq!(f.wire.count("artifact.create"), 2);
    assert_eq!(f.wire.count("artifact.append"), 1);
    assert_eq!(f.wire.count("artifact.seal"), 0);
    assert_eq!(f.wire.count("close/prefrontal"), 1);
    assert_eq!(f.wire.count("job.started"), 3);
}

#[tokio::test(start_paused = true)]
async fn hung_creates_are_each_bounded_and_do_not_extend_storage_past_sixty_seconds() {
    let f = fixture(false, REPLY_BODY_MAX);
    f.wire.set("artifact.create", (0..4).map(|_| Answer::Hang));
    let task = f.launch(scope(false), json!({"prompt":"fox","count":4}), never());
    f.wire.wait("artifact.create", 1).await;
    let storage_observed = Instant::now();
    for next in 2..=4 {
        tokio::time::advance(Duration::from_secs(14)).await;
        assert_eq!(f.wire.count("artifact.create"), next - 1);
        f.wire.wait("artifact.create", next).await;
    }
    let err = task.await.unwrap().unwrap_err();
    assert_eq!(image_codes(&err), ["artifact_unavailable"; 4]);
    assert!(storage_observed.elapsed() <= Duration::from_secs(60));
    assert_eq!(err.detail.unwrap()["billed_images"], 4);
    assert_eq!(f.wire.count("close/prefrontal"), 1);
}

#[tokio::test(start_paused = true)]
async fn failed_append_or_seal_does_not_claim_the_unsealed_id() {
    for lost_step in ["artifact.append", "artifact.seal"] {
        let f = fixture(false, REPLY_BODY_MAX);
        add_output(&f, output());
        add_output(&f, image_output(&padded_pixel(INLINE_MAX + 1)));
        f.wire.set(
            "artifact.create",
            [
                Answer::Json(success(FIRST)),
                Answer::Json(streaming(SECOND, 47_613)),
            ],
        );
        f.wire.set(lost_step, [Answer::Lost]);
        let reply = f
            .invoke(Some(&scope(false)), json!({"prompt":"fox","count":2}))
            .await
            .unwrap();
        let text = result_text(&reply);
        assert!(text.contains(FIRST));
        assert!(!text.contains(SECOND));
        assert!(text.contains("image 2: artifact_unavailable"));
        assert_eq!(
            f.wire.count("artifact.seal"),
            usize::from(lost_step == "artifact.seal")
        );
        assert_eq!(reply["content"].as_array().unwrap().len(), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn unwraps_linked_output_object_and_refuses_a_sibling_object_before_storage() {
    let f = fixture(false, REPLY_BODY_MAX);
    f.runner.wrap_next.store(true, Ordering::SeqCst);
    let reply = f.invoke(Some(&scope(false)), params()).await.unwrap();
    check_attached(&reply, &pixel());
    let job_id: String = f
        .runner
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row("SELECT id FROM jobs", [], |row| row.get(0))
        .unwrap();
    let wrapper = f
        .image
        .lane
        .jobs
        .result(TOOL_PRINCIPAL, ResultRequest::new(job_id.clone()))
        .await
        .unwrap();
    let JobOutput::Object(ref object) = wrapper else {
        panic!("expected a stored wrapper")
    };
    let object_id = object.output_object.object_id.as_deref().unwrap();
    assert!(f
        .image
        .lane
        .objects
        .referenced_by_job(object_id, &job_id)
        .unwrap());

    // Simulate a done result whose link was not written. The lane normally
    // records output references as part of finishing a job.
    f.runner.store.lock().unwrap().connection().execute_batch(
        "CREATE TRIGGER skip_sibling_link BEFORE INSERT ON object_job_references
         WHEN EXISTS(SELECT 1 FROM object_job_references WHERE object_id=NEW.object_id AND job_id<>NEW.job_id)
         BEGIN SELECT RAISE(IGNORE); END;",
    ).unwrap();
    add_output(&f, wrapper);
    let reply = f
        .invoke(Some(&scope(false)), json!({"prompt":"fox","count":2}))
        .await
        .unwrap();
    assert_eq!(
        f.wire.count("artifact.create"),
        2,
        "unlinked output must not create an artifact"
    );
    assert!(result_text(&reply).contains("image 1: output_unavailable"));
    assert!(result_text(&reply).contains("image 2: image/png"));
    check_attached(&reply, &pixel());
}

#[tokio::test(start_paused = true)]
async fn storage_failure_without_a_delivery_keeps_snapshot_spend() {
    for local in [false, true] {
        let f = fixture(local, REPLY_BODY_MAX);
        f.wire.set("artifact.create", [Answer::Lost]);
        let err = f.invoke(Some(&scope(false)), params()).await.unwrap_err();
        assert_eq!(err.code, "artifact_unavailable");
        let detail = err.detail.unwrap();
        assert_eq!(detail["retryable"], local);
        assert_eq!(
            detail.get("billed_images"),
            (!local).then_some(json!(1)).as_ref()
        );
    }
}

fn padded_pixel(size: usize) -> Vec<u8> {
    // Storage tests exercise byte transport, not the runner's PNG decoder.
    let mut bytes = pixel();
    bytes.resize(size, 0);
    bytes
}
