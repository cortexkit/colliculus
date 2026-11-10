use super::{ObjectService, UploadAppendHead};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{
    errors::{Refusal, RefusalClass, RefusalDetail},
    jobs::JobOutput,
    objects::{verify_object, MediaValue, OutputObject, UploadBeginRequest, UploadCommitRequest},
    CHUNK_MAX, MESSAGE_MAX,
};
use sha2::{Digest, Sha256};

fn invalid() -> Refusal {
    Refusal::new(
        "invalid_output".into(),
        "engine output cannot be encoded as media".into(),
        RefusalDetail::new(RefusalClass::Permanent),
    )
}

fn media(output: &mut JobOutput) -> Vec<&mut MediaValue> {
    match output {
        JobOutput::Synthesize(output) => vec![&mut output.audio],
        JobOutput::Image(output) => output.images.iter_mut().collect(),
        JobOutput::Video(output) => vec![&mut output.video],
        JobOutput::Object(output) => vec![&mut output.output_object],
        _ => vec![],
    }
}

async fn store<S: ObjectService + ?Sized>(
    objects: &S,
    principal: &str,
    job_id: &str,
    mime: &str,
    bytes: &[u8],
) -> Result<MediaValue, Refusal> {
    let hash = format!("{:x}", Sha256::digest(bytes));
    let upload = objects
        .upload_begin(
            principal,
            UploadBeginRequest::new(mime.into(), bytes.len() as u64, hash.clone()),
        )
        .await?;
    for (index, chunk) in bytes.chunks(CHUNK_MAX as usize).enumerate() {
        objects
            .upload_append_framed(
                principal,
                UploadAppendHead {
                    upload_id: upload.upload_id.clone(),
                    offset: index as u64 * CHUNK_MAX,
                },
                chunk,
            )
            .await?;
    }
    objects
        .upload_commit(
            principal,
            UploadCommitRequest::new(upload.upload_id.clone()),
        )
        .await?;
    objects
        .reference_for_job(principal, &upload.upload_id, job_id)
        .await?;
    Ok(MediaValue::new(mime.into(), bytes.len() as u64, hash).with_object_id(upload.upload_id))
}

pub(super) async fn prepare<S: ObjectService + ?Sized>(
    objects: &S,
    principal: &str,
    job_id: &str,
    mut output: JobOutput,
) -> Result<JobOutput, Refusal> {
    loop {
        let oversized = serde_json::to_vec(&output).map_err(|_| invalid())?.len() > MESSAGE_MAX;
        let mut values = media(&mut output);
        values.sort_by_key(|value| std::cmp::Reverse(value.bytes));
        let Some(value) = values
            .into_iter()
            .find(|value| value.data.is_some() && (value.bytes > CHUNK_MAX || oversized))
        else {
            break;
        };
        let bytes = STANDARD
            .decode(value.data.as_ref().unwrap())
            .map_err(|_| invalid())?;
        verify_object(&bytes, value.bytes, &value.sha256).map_err(|_| invalid())?;
        let stored = store(objects, principal, job_id, &value.mime, &bytes).await?;
        value.data = None;
        value.object_id = stored.object_id;
    }
    if serde_json::to_vec(&output).map_err(|_| invalid())?.len() > MESSAGE_MAX {
        let bytes = serde_json::to_vec(&output).map_err(|_| invalid())?;
        output = JobOutput::Object(OutputObject::new(
            store(objects, principal, job_id, "application/json", &bytes).await?,
        ));
    }
    Ok(output)
}

#[cfg(test)]
mod tests;
