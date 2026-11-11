use super::*;

#[tokio::test]
async fn stub_refuses_until_the_protocol_is_implemented() {
    let request = crate::openai::tests::request("http://127.0.0.1", "gpt-transcribe", &[]);
    assert_eq!(
        Elevenlabs::new().run(request).await.unwrap_err().code,
        "not_implemented"
    );
}
