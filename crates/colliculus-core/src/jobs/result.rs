//! Reads a finished job's result inside this process, the way its engine gave it.

use super::JobService;
use crate::objects::ObjectService;
use cortexkit_role_media::{
    describe::Kind,
    errors::{Refusal, RefusalClass, RefusalDetail},
    jobs::{JobOutput, ResultRequest},
    objects::verify_object,
};

/// The longest transcripts are 8 MiB of text, which JSON's escapes can make up
/// to six times as long. The words with their times come on top.
const WHOLE_MAX: u64 = 64 * 1024 * 1024;

/// The result of a finished job of this kind. An answer too long for one message
/// is stored as one JSON object, and that object is read and opened here. Files
/// that the result names stay where they are.
pub async fn read_result(
    jobs: &dyn JobService,
    objects: &dyn ObjectService,
    principal: &str,
    job_id: String,
    kind: &Kind,
) -> Result<JobOutput, Refusal> {
    let output = match jobs.result(principal, ResultRequest::new(job_id)).await? {
        JobOutput::Object(whole) => {
            let stored = whole.output_object;
            if stored.bytes > WHOLE_MAX {
                return Err(unreadable());
            }
            // The store checks that the object belongs to this caller and has the
            // type, length and digest named here. The bytes are hashed below.
            let (_, bytes) = objects
                .resolve_input(principal, &stored, "output_object")
                .await?;
            verify_object(&bytes, stored.bytes, &stored.sha256).map_err(|_| unreadable())?;
            serde_json::from_slice(&bytes).map_err(|_| unreadable())?
        }
        output => output,
    };
    match (kind, &output) {
        (Kind::Transcribe, JobOutput::Transcribe(_))
        | (Kind::Synthesize, JobOutput::Synthesize(_))
        | (Kind::Image, JobOutput::Image(_))
        | (Kind::Video, JobOutput::Video(_)) => Ok(output),
        _ => Err(unreadable()),
    }
}

fn unreadable() -> Refusal {
    Refusal::new(
        "job_result_unreadable".into(),
        "the job's stored result can't be read".into(),
        RefusalDetail::new(RefusalClass::Permanent),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        clock::SystemClock,
        objects::{Objects, StoredFor},
        store::Store,
    };
    use async_trait::async_trait;
    use cortexkit_role_media::{
        jobs::{SynthesizeOutput, TranscribeOutput},
        objects::{MediaValue, OutputObject},
        MESSAGE_MAX,
    };
    use sha2::{Digest, Sha256};
    use std::sync::{Arc, Mutex};

    struct Done(JobOutput);
    #[async_trait]
    impl JobService for Done {
        async fn result(&self, _: &str, _: ResultRequest) -> Result<JobOutput, Refusal> {
            Ok(self.0.clone())
        }
    }

    fn transcript(text: &str) -> JobOutput {
        JobOutput::Transcribe(TranscribeOutput::new(text.into(), vec![], false))
    }

    async fn stored(objects: &Objects, owner: &str, output: &JobOutput) -> MediaValue {
        let bytes = serde_json::to_vec(output).unwrap();
        let sha256 = format!("{:x}", Sha256::digest(&bytes));
        objects
            .store_bytes(
                owner,
                "application/json",
                &bytes,
                sha256,
                StoredFor::Job("job"),
            )
            .await
            .unwrap()
    }

    async fn read(objects: &Objects, output: JobOutput) -> Result<JobOutput, String> {
        read_result(
            &Done(output),
            objects,
            "alice",
            "job".into(),
            &Kind::Transcribe,
        )
        .await
        .map_err(|error| error.code)
    }

    #[tokio::test]
    async fn an_answer_stored_as_one_object_is_opened_only_if_it_is_the_right_one() {
        let mut store = Store::in_memory().unwrap();
        store.migrate(crate::objects::migrations()).unwrap();
        let objects = Objects::new(Arc::new(Mutex::new(store)), Arc::new(SystemClock));
        let whole = |value| JobOutput::Object(OutputObject::new(value));

        let long = transcript(&"word ".repeat(MESSAGE_MAX / 4));
        let answer = objects
            .prepare_output("alice", "job", long.clone())
            .await
            .unwrap();
        assert!(matches!(answer, JobOutput::Object(_)));
        assert!(read(&objects, answer).await.unwrap() == long);
        let short = transcript("inline");
        assert_eq!(read(&objects, short.clone()).await, Ok(short.clone()));

        let foreign = stored(&objects, "bob", &short).await;
        assert_eq!(
            read(&objects, whole(foreign)).await.unwrap_err(),
            "unknown_object"
        );
        let mine = stored(&objects, "alice", &short).await;
        let mut longer = mine.clone();
        longer.bytes += 1;
        let mut other = mine.clone();
        other.sha256 = "0".repeat(64);
        for changed in [longer, other] {
            assert!(read(&objects, whole(changed)).await.is_err());
        }
        let speech = JobOutput::Synthesize(SynthesizeOutput::new(mine.clone()));
        for wrong in [speech, whole(mine)] {
            let value = stored(&objects, "alice", &wrong).await;
            assert_eq!(
                read(&objects, whole(value)).await.unwrap_err(),
                "job_result_unreadable"
            );
        }
    }
}
