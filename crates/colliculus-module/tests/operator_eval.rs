//! Operator-only, billable: runs colliculus's hosted reference evaluation on
//! the real daemon's colliculus and waits for it to finish. Every clip is a real admitted
//! job, so it spends money and writes usage records like any other job.
//!
//! `cargo test --locked -p colliculus-module --features operator-eval --test operator_eval run_eval -- --ignored --nocapture`
//!
//! The running module must be built with the same feature. Released programs aren't,
//! and answer `unknown_operation`.
//!
//! Run it as the local operator, with no module identity: leave
//! `SUBC_MODULE_ID` and `SUBC_LAUNCH_NONCE` unset, so the daemon admits the
//! connection as a direct local client. colliculus admits evaluation calls
//! only from such a client. Required environment:
//! - `COLLICULUS_EVAL_CONNECTION`: the real daemon's connection.json path.
//! - `COLLICULUS_EVAL_SET`: absolute path of the reference set folder
//!   (phrases.tsv, audio/pNN-VOICE.wav, and bias.txt when bias is on).
//! - `COLLICULUS_EVAL_OUTPUT`: absolute path of a new TSV; it must not exist.
//!
//! Optional: `COLLICULUS_EVAL_BIAS=on` sends the set's bias terms, which needs
//! the setting `/privacy/transcribe/bias_remote`;
//! `COLLICULUS_EVAL_PUBLISH_AS=<set id>` publishes each engine's score to
//! routing under that id (refused together with bias). Without it nothing is
//! published, which is what a one-off measurement wants.

use std::{path::PathBuf, time::Duration};

use serde_json::{json, Value};
use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

fn required(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| panic!("set {name}; see the instructions in operator_eval.rs"))
}

async fn call(consumer: &SubcConsumer, method: &str, params: Value) -> Value {
    let reply = consumer
        .call(
            RouteTarget::ManagementSurface {
                module_id: "colliculus".into(),
            },
            BindIdentity::new("colliculus-eval", "media"),
            serde_json::to_vec(&json!({"method": method, "params": params})).unwrap(),
            CallOptions::default(),
        )
        .await
        .unwrap_or_else(|error| panic!("{method} was refused: {error:?}"));
    cortexkit_role_media::wire::read_reply(&reply)
        .unwrap_or_else(|_| panic!("{method} returned an invalid shape"))
}

#[tokio::test]
#[ignore = "operator-run only; billable vendor calls through the placed daemon"]
async fn run_eval() {
    let connection = PathBuf::from(required("COLLICULUS_EVAL_CONNECTION"));
    let mut params = json!({
        "set_dir": required("COLLICULUS_EVAL_SET"),
        "output": required("COLLICULUS_EVAL_OUTPUT"),
        "bias": std::env::var("COLLICULUS_EVAL_BIAS").is_ok_and(|value| value == "on"),
    });
    if let Ok(set_id) = std::env::var("COLLICULUS_EVAL_PUBLISH_AS") {
        params["publish_as"] = json!(set_id);
    }
    let consumer = SubcConsumer::connect(&connection, ConsumerOptions::default())
        .await
        .unwrap_or_else(|_| panic!("could not connect to the real daemon"));
    let started = call(&consumer, "colliculus.eval_start", params).await;
    let run_id = started["run_id"].as_str().expect("run_id").to_owned();
    loop {
        let status = call(
            &consumer,
            "colliculus.eval_status",
            json!({"run_id": run_id}),
        )
        .await;
        match status["state"].as_str() {
            Some("running") => tokio::time::sleep(Duration::from_secs(2)).await,
            _ => {
                println!("{}", serde_json::to_string_pretty(&status).unwrap());
                assert_eq!(status["state"], "done", "evaluation did not finish");
                break;
            }
        }
    }
    consumer.close().await;
}
