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
    let Some(document) = convert(&bytes) else {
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
        Ok(_) => fs::rename(&legacy, &backup),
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

fn convert(bytes: &[u8]) -> Option<serde_json::Value> {
    let text = std::str::from_utf8(bytes).ok()?;
    let old: Config = toml::from_str(text).ok()?;
    let document = serde_json::to_value(toml::from_str::<toml::Value>(text).ok()?).ok()?;
    // Do not materialize defaults in the destination: omitted settings should
    // keep inheriting defaults, including the live dictation privacy fallback.
    (validate_document(&document, "colliculus").ok()? == old).then_some(document)
}
