//! Operator-only smoke against a real daemon: a plain program cannot use live dictation.
//!
//! `cargo test --locked -p colliculus-module --test live_stream live_stream -- --ignored --nocapture`
//!
//! After installing the module, set `COLLICULUS_SMOKE_CONNECTION` to the daemon's
//! connection.json path. Leave `SUBC_MODULE_ID` and `SUBC_LAUNCH_NONCE` unset.
//! This test sends no audio and needs no provider credential or credit.

use std::{path::PathBuf, time::Duration};

use serde_json::json;
use subc_client_rs::consumer::{CallError, CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

#[tokio::test]
#[ignore = "operator-only: requires an installed module in a real daemon"]
async fn live_stream_refuses_plain_programs() {
    assert!(std::env::var_os("SUBC_MODULE_ID").is_none());
    assert!(std::env::var_os("SUBC_LAUNCH_NONCE").is_none());
    let connection = PathBuf::from(
        std::env::var_os("COLLICULUS_SMOKE_CONNECTION").expect("set COLLICULUS_SMOKE_CONNECTION"),
    );
    let consumer = SubcConsumer::connect(&connection, ConsumerOptions::default())
        .await
        .unwrap_or_else(|_| panic!("could not connect to daemon"));

    for method in ["media.stream_transcribe", "media.stream_audio"] {
        // Even a build without the caller check can't start work with null params.
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            consumer.call(
                RouteTarget::ManagementSurface {
                    module_id: "colliculus".into(),
                },
                BindIdentity::new("colliculus-smoke", "media"),
                serde_json::to_vec(&json!({"method":method, "params":null})).unwrap(),
                CallOptions::default(),
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("{method} timed out"));
        let Err(CallError::Module(error)) = result else {
            panic!("{method} should return a module refusal");
        };
        assert_eq!(error.code, "not_admitted", "{method}");
        let detail = error.detail.expect("module refusal detail");
        assert_eq!(detail["class"], "permanent", "{method}");
        assert_eq!(detail["causes"][0]["code"], "not_allowed_here", "{method}");
    }
    consumer.close().await;
}
