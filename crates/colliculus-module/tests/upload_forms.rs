#![cfg(feature = "test-fakes")]

mod harness;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_core::objects::Objects;
use cortexkit_role_media::objects::{UploadBeginRequest, UploadCommitAnswer, UploadState};
use cortexkit_role_media_conformance::subject::MediaSubject;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use subc_client_rs::{ModuleStopHandle, ServeOptions};
use subc_protocol::{decode_header, Flags, Frame, FrameType, Priority, HEADER_LEN};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

async fn read_frame(stream: &mut TcpStream) -> Frame {
    timeout(Duration::from_secs(5), async {
        let mut header = [0; HEADER_LEN];
        stream.read_exact(&mut header).await.unwrap();
        let header = decode_header(&header).unwrap();
        let mut body = vec![0; header.len as usize];
        stream.read_exact(&mut body).await.unwrap();
        Frame::from_wire(header, body)
    })
    .await
    .unwrap()
}

async fn write_frame(
    stream: &mut TcpStream,
    ty: FrameType,
    channel: u16,
    corr: u64,
    binary: bool,
    body: Vec<u8>,
) {
    let frame = Frame::build(
        ty,
        Flags::new(binary, Priority::Interactive, false),
        channel,
        if channel == 0 { 0 } else { 1 },
        corr,
        body,
    )
    .unwrap();
    stream.write_all(&frame.header.encode()).await.unwrap();
    stream.write_all(&frame.body).await.unwrap();
}

async fn auth_json(stream: &mut TcpStream) -> Value {
    let length = stream.read_u32_le().await.unwrap();
    assert!(length < 4096);
    let mut bytes = vec![0; length as usize];
    stream.read_exact(&mut bytes).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

// The loopback daemon implements only the documented handshake, not daemon policy.
fn proof(key: &[u8], domain: &[u8], client: &[u8], server: &[u8], daemon: &[u8]) -> Vec<u8> {
    let mut inner = [0x36; 64];
    let mut outer = [0x5c; 64];
    for (index, byte) in key.iter().enumerate() {
        inner[index] ^= byte;
        outer[index] ^= byte;
    }
    let mut hash = Sha256::new();
    hash.update(inner);
    hash.update(domain);
    hash.update(client);
    hash.update(server);
    hash.update(daemon);
    let mut result = Sha256::new();
    result.update(outer);
    result.update(hash.finalize());
    result.finalize().to_vec()
}

async fn connect(
    handler: colliculus_module::service::Handler,
) -> (
    TcpStream,
    tokio::task::JoinHandle<()>,
    ModuleStopHandle,
    tempfile::TempDir,
) {
    std::fs::create_dir_all("target/scratch").unwrap();
    let directory = tempfile::tempdir_in("target/scratch").unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let key = [
        uuid::Uuid::new_v4().as_bytes().as_slice(),
        uuid::Uuid::new_v4().as_bytes().as_slice(),
    ]
    .concat();
    let daemon = uuid::Uuid::new_v4().as_bytes().to_vec();
    let path = directory.path().join("connection.json");
    let bytes = serde_json::to_vec(&json!({
        "schema":1, "wire_version":subc_protocol::PROTOCOL_VERSION,
        "endpoints":[{"host":"127.0.0.1", "port":listener.local_addr().unwrap().port()}],
        "key":key, "daemon_id":daemon, "pid":std::process::id(), "daemon_ver":"0.40.0",
    }))
    .unwrap();
    // The SDK refuses a connection file other accounts can read; on Windows a
    // plain write inherits the folder's access list, which may grant them.
    #[cfg(windows)]
    {
        use std::io::Write;
        subc_os::windows_acl::create_private_file(&path)
            .unwrap()
            .write_all(&bytes)
            .unwrap();
    }
    #[cfg(not(windows))]
    std::fs::write(&path, bytes).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let stop = ModuleStopHandle::new();
    let options = ServeOptions::default().with_stop_handle(stop.clone());
    let serving = tokio::spawn(async move {
        options
            .serve_with(&path, handler.manifest().unwrap(), handler)
            .await
            .unwrap();
    });
    let mut stream = timeout(Duration::from_secs(5), async {
        let (mut stream, _) = listener.accept().await.unwrap();
        let hello = auth_json(&mut stream).await;
        let client: Vec<u8> = serde_json::from_value(hello["client_nonce"].clone()).unwrap();
        let server = [
            uuid::Uuid::new_v4().as_bytes().as_slice(),
            uuid::Uuid::new_v4().as_bytes().as_slice(),
        ]
        .concat();
        let answer = serde_json::to_vec(&json!({
            "daemon_id":daemon, "server_nonce":server, "daemon_ver":"0.40.0",
            "server_proof":proof(&key, b"subc-server-v1", &client, &server, &daemon),
        }))
        .unwrap();
        stream.write_u32_le(answer.len() as u32).await.unwrap();
        stream.write_all(&answer).await.unwrap();
        let auth = auth_json(&mut stream).await;
        assert!(
            auth["client_auth"] == json!(proof(&key, b"subc-client-v1", &client, &server, &daemon))
        );
        stream
    })
    .await
    .unwrap();
    let hello = read_frame(&mut stream).await;
    assert_eq!(hello.header.ty, FrameType::Hello);
    write_frame(
        &mut stream,
        FrameType::HelloAck,
        0,
        hello.header.corr,
        false,
        serde_json::to_vec(&json!({
            "negotiated_ver":subc_protocol::PROTOCOL_VERSION, "subc_ops":[], "subc_capabilities":[],
        }))
        .unwrap(),
    )
    .await;
    write_frame(
        &mut stream,
        FrameType::Request,
        0,
        1,
        false,
        serde_json::to_vec(&json!({
            "op":"route.bind", "route_channel":7, "epoch":1,
            "target":{"kind":"management_surface", "module_id":"colliculus"},
            "identity":{"harness":"invented-harness", "session":"invented-session"},
            "principal":{"kind":"reserved", "module_id":"callosum"},
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(read_frame(&mut stream).await.header.ty, FrameType::Response);
    (stream, serving, stop, directory)
}

async fn call(
    stream: &mut TcpStream,
    corr: &mut u64,
    method: &str,
    params: Value,
    payload: Option<&[u8]>,
) -> (FrameType, Value) {
    *corr += 1;
    let head = json!({"method":method, "params":params});
    let body = match payload {
        Some(bytes) => subc_protocol::framed_body::encode(&head, bytes).unwrap(),
        None => serde_json::to_vec(&head).unwrap(),
    };
    write_frame(
        stream,
        FrameType::Request,
        7,
        *corr,
        payload.is_some(),
        body,
    )
    .await;
    let answer = read_frame(stream).await;
    assert_eq!(answer.header.corr, *corr);
    let body: Value = serde_json::from_slice(&answer.body).unwrap();
    // A success arrives as {"result": <answer>}; a refusal's ERROR body is bare.
    let body = match answer.header.ty {
        FrameType::Response => {
            let Value::Object(mut envelope) = body else {
                panic!("response body is not an object")
            };
            let result = envelope.remove("result").expect("result envelope");
            assert!(envelope.is_empty(), "envelope carries only result");
            result
        }
        _ => body,
    };
    (answer.header.ty, body)
}

#[tokio::test]
async fn binary_uploads_match_across_base64_framed_and_interleaved_appends() {
    let subject = harness::Harness::with_factory(Arc::new(|fixtures| {
        let mut services = harness::empty_services(fixtures);
        services.objects = Arc::new(Objects::new(
            fixtures.store.clone(),
            Arc::new(fixtures.clock.clone()),
        ));
        services
    }))
    .await
    .unwrap();
    let (mut stream, serving, stop, _directory) = connect(subject.handler().await).await;
    let mut corr = 100;
    let bytes: Vec<u8> = (0..131_357)
        .map(|index| ((index * 73 + index / 251) % 256) as u8)
        .collect();
    assert!(std::str::from_utf8(&bytes).is_err());
    let hash = format!("{:x}", Sha256::digest(&bytes));
    let metadata = UploadBeginRequest::new(
        "application/octet-stream".into(),
        bytes.len() as u64,
        hash.clone(),
    );
    let mut objects = Vec::new();
    let mut readbacks = Vec::new();
    for form in 0..3 {
        let (ty, begin) = call(
            &mut stream,
            &mut corr,
            "media.upload_begin",
            serde_json::to_value(&metadata).unwrap(),
            None,
        )
        .await;
        assert_eq!(ty, FrameType::Response);
        let id = begin["upload_id"].as_str().unwrap().to_owned();
        objects.push(id.clone());
        let mut offset = 0;
        for (index, chunk) in bytes.chunks(7_919).enumerate() {
            let framed = form == 1 || (form == 2 && index % 2 == 1);
            if framed {
                let (ty, refused) = call(
                    &mut stream,
                    &mut corr,
                    "media.upload_append",
                    json!({"upload_id":id, "offset":offset, "data":STANDARD.encode(chunk)}),
                    Some(chunk),
                )
                .await;
                assert_eq!(ty, FrameType::Error);
                assert_eq!(refused["code"], "invalid_params");
                assert_eq!(refused["detail"]["field"], "data");
                let (ty, status) = call(
                    &mut stream,
                    &mut corr,
                    "media.upload_status",
                    json!({"upload_id":id}),
                    None,
                )
                .await;
                assert_eq!(ty, FrameType::Response);
                assert_eq!(status, json!({"state":"open", "received":offset}));
            }
            let mut head = json!({"upload_id":id, "offset":offset});
            if !framed {
                head["data"] = json!(STANDARD.encode(chunk));
            }
            let (ty, answer) = call(
                &mut stream,
                &mut corr,
                "media.upload_append",
                head,
                framed.then_some(chunk),
            )
            .await;
            assert_eq!(ty, FrameType::Response);
            offset += chunk.len() as u64;
            assert_eq!(answer, json!({"received":offset}));
        }
        assert_eq!(offset, bytes.len() as u64);
        let (ty, committed) = call(
            &mut stream,
            &mut corr,
            "media.upload_commit",
            json!({"upload_id":id}),
            None,
        )
        .await;
        assert_eq!(ty, FrameType::Response);
        let committed: UploadCommitAnswer = serde_json::from_value(committed).unwrap();
        assert_eq!(committed.state, UploadState::Committed);
        assert_eq!(committed.bytes, bytes.len() as u64);
        assert_eq!(committed.sha256, hash);
        assert_eq!(committed.mime, metadata.mime);
        let (ty, read) = call(
            &mut stream,
            &mut corr,
            "media.read",
            json!({"object_id":id, "offset":0, "length":2_097_152}),
            None,
        )
        .await;
        assert_eq!(ty, FrameType::Response);
        let readback = STANDARD.decode(read["data"].as_str().unwrap()).unwrap();
        assert_eq!(readback, bytes);
        readbacks.push(readback);
    }
    assert_eq!(
        objects
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        3
    );
    assert_eq!(readbacks[0], readbacks[1]);
    assert_eq!(readbacks[1], readbacks[2]);
    stop.stop();
    assert_eq!(read_frame(&mut stream).await.header.ty, FrameType::Goodbye);
    timeout(Duration::from_secs(5), serving)
        .await
        .unwrap()
        .unwrap();
    subject.shutdown().await.unwrap();
}

#[tokio::test]
async fn module_clock_deletes_idle_uploads_and_unreferenced_committed_bytes() {
    let subject = harness::Harness::with_factory(Arc::new(|fixtures| {
        let mut services = harness::empty_services(fixtures);
        services.objects = Arc::new(Objects::new(
            fixtures.store.clone(),
            Arc::new(fixtures.clock.clone()),
        ));
        services
    }))
    .await
    .unwrap();
    let request = |method: &str, params| {
        cortexkit_role_media_conformance::subject::Request::new(method, params)
    };
    let metadata = json!({"mime":"application/octet-stream", "bytes":1, "sha256":format!("{:x}", Sha256::digest([0x80]))});
    let open = subject
        .call_as("alice", request("media.upload_begin", metadata.clone()))
        .await
        .unwrap()["result"]["upload_id"]
        .as_str()
        .unwrap()
        .to_owned();
    subject.advance_clock(100).await.unwrap();
    let committed = subject
        .call_as("alice", request("media.upload_begin", metadata))
        .await
        .unwrap()["result"]["upload_id"]
        .as_str()
        .unwrap()
        .to_owned();
    subject
        .call_as(
            "alice",
            request(
                "media.upload_append",
                json!({"upload_id":committed, "offset":0, "data":"gA=="}),
            ),
        )
        .await
        .unwrap();
    subject
        .call_as(
            "alice",
            request("media.upload_commit", json!({"upload_id":committed})),
        )
        .await
        .unwrap();
    subject.advance_clock(3_599_900).await.unwrap();
    assert_eq!(
        subject
            .call_as(
                "alice",
                request("media.upload_status", json!({"upload_id":open}))
            )
            .await
            .unwrap()["result"]["state"],
        "gone"
    );
    subject.advance_clock(100).await.unwrap();
    let error = subject
        .call_as(
            "alice",
            request(
                "media.read",
                json!({"object_id":committed, "offset":0, "length":1}),
            ),
        )
        .await
        .unwrap_err();
    assert_eq!(error.refusal.unwrap()["code"], "unknown_object");
    for table in ["object_uploads", "object_values"] {
        let count: i64 = subject
            .fixtures
            .store
            .lock()
            .unwrap()
            .connection()
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(count, 0);
    }
    subject.shutdown().await.unwrap();
}
