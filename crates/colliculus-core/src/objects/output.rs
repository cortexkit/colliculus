use super::{ObjectService, StoredFor};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{
    errors::{Refusal, RefusalClass, RefusalDetail},
    jobs::JobOutput,
    objects::{MediaValue, OutputObject},
    CHUNK_MAX, MESSAGE_MAX,
};
use sha2::{Digest, Sha256};
use std::cmp::Reverse;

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

/// Move an inline value's bytes into an object that the job keeps.
async fn externalize<S: ObjectService + ?Sized>(
    objects: &S,
    principal: &str,
    job_id: &str,
    value: &mut MediaValue,
) -> Result<(), Refusal> {
    let bytes = STANDARD
        .decode(value.data.take().unwrap_or_default())
        .map_err(|_| invalid())?;
    let sha256 = format!("{:x}", Sha256::digest(&bytes));
    if bytes.len() as u64 != value.bytes || sha256 != value.sha256 {
        return Err(invalid());
    }
    let stored = objects
        .store_bytes(
            principal,
            &value.mime,
            &bytes,
            sha256,
            StoredFor::Job(job_id),
        )
        .await?;
    value.object_id = stored.object_id;
    Ok(())
}

pub(super) async fn prepare<S: ObjectService + ?Sized>(
    objects: &S,
    principal: &str,
    job_id: &str,
    mut output: JobOutput,
) -> Result<JobOutput, Refusal> {
    // A value over the chunk limit can never stay inline, so it goes before
    // the rest is encoded to see whether that fits.
    for value in media(&mut output) {
        if value.data.is_some() && value.bytes > CHUNK_MAX {
            externalize(objects, principal, job_id, value).await?;
        }
    }
    loop {
        let encoded = serde_json::to_vec(&output).map_err(|_| invalid())?;
        let mut excess = encoded.len().saturating_sub(MESSAGE_MAX);
        if excess == 0 {
            return Ok(output);
        }
        let mut inline: Vec<_> = media(&mut output)
            .into_iter()
            .filter(|value| value.data.is_some())
            .collect();
        if inline.is_empty() {
            let sha256 = format!("{:x}", Sha256::digest(&encoded));
            let stored = objects
                .store_bytes(
                    principal,
                    "application/json",
                    &encoded,
                    sha256,
                    StoredFor::Job(job_id),
                )
                .await?;
            return Ok(JobOutput::Object(OutputObject::new(stored)));
        }
        drop(encoded);
        inline.sort_by_key(|value| Reverse(value.bytes));
        for value in inline {
            if excess == 0 {
                break;
            }
            // The id that replaces the data takes some room too. That can only
            // make this stop too early, and the next round measures again.
            excess = excess.saturating_sub(value.data.as_ref().map_or(0, String::len));
            externalize(objects, principal, job_id, value).await?;
        }
    }
}

#[cfg(test)]
mod tests;
