use super::{managed::validate_document, user_file, Config};
use std::{
    fs,
    io::{self, Write},
    path::Path,
};

pub(crate) fn migrate_legacy_settings(config_home: &Path) -> io::Result<()> {
    let user_file = user_file(config_home);
    let legacy = config_home.join("cortexkit/colliculus/config.toml");
    let backup = legacy.with_file_name("config.toml.migrated");
    if exists(&user_file)? || exists(&backup)? {
        return Ok(());
    }
    let bytes = match fs::read(&legacy) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let Some((document, dropped_name_lists)) = convert(&bytes) else {
        tracing::warn!(path = %legacy.display(), "Invalid legacy settings left in place");
        return Ok(());
    };
    // Stage alongside the destination so publication never exposes a partial
    // file or overwrites settings written by the daemon while we were converting.
    let mut staged =
        tempfile::NamedTempFile::new_in(user_file.parent().expect("settings directory"))?;
    serde_json::to_writer_pretty(&mut staged, &document)?;
    staged.write_all(b"\n")?;
    staged.as_file().sync_all()?;
    match staged.persist_noclobber(&user_file) {
        Ok(_) => {
            fs::rename(&legacy, &backup)?;
            if !dropped_name_lists.is_empty() {
                tracing::info!(kinds = %dropped_name_lists.join(", "), "Dropped legacy name-list settings for media that never sends names");
            }
            Ok(())
        }
        Err(error) if error.error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        Err(error) => Err(error.error),
    }
}

fn exists(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn convert(bytes: &[u8]) -> Option<(serde_json::Value, Vec<&'static str>)> {
    let text = std::str::from_utf8(bytes).ok()?;
    let mut value = toml::from_str::<toml::Value>(text).ok()?;
    let settings = value.as_table_mut()?;
    settings.remove("usage_reader");
    settings.remove("context_readers");
    let mut dropped_name_lists = Vec::new();
    // Legacy settings let live dictation follow the voice-message privacy rule
    // when it had none of its own. The managed settings have no such follow,
    // so write the rule out explicitly rather than loosen live dictation.
    if let Some(privacy) = value.get_mut("privacy").and_then(toml::Value::as_table_mut) {
        if !privacy.contains_key("stream_transcribe") {
            if let Some(rule) = privacy.get("transcribe").cloned() {
                privacy.insert("stream_transcribe".into(), rule);
            }
        }
        for kind in ["image", "realtime", "synthesize", "video"] {
            if let Some(rule) = privacy.get_mut(kind).and_then(toml::Value::as_table_mut) {
                if let Some(bias_remote) = rule.remove("bias_remote") {
                    if bias_remote.as_bool()? {
                        dropped_name_lists.push(kind);
                    }
                }
            }
        }
    }
    let old: Config = value.clone().try_into().ok()?;
    let document = serde_json::to_value(value).ok()?;
    // Do not materialize defaults in the destination: omitted settings should
    // keep inheriting defaults.
    (validate_document(&document, "colliculus").ok()? == old)
        .then_some((document, dropped_name_lists))
}
