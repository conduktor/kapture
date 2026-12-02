//! Persisted connection profiles.
//!
//! Profile metadata (name, bootstrap, `topic_pattern`, SR URL, auth mechanism,
//! username, TLS flag, cert paths) lives in a JSON file under Tauri's
//! `app_config_dir`. Secrets (SASL password and TLS key password) live in a
//! sibling `secrets.json` file with mode `0600` on Unix — same posture as
//! `~/.aws/credentials`, `~/.config/gcloud/`, `~/.config/gh/`, and friends.
//! The files are created with that mode (never widened then narrowed), the
//! directory is `0700`, and files or a directory found with wider
//! permissions are narrowed when the store opens.
//!
//! ### Why a file, not the OS keychain?
//!
//! The macOS Keychain ACL prompts the user every time the binary
//! signature changes — i.e. on every `cargo run` / `tauri dev` rebuild
//! during development. The previous keyring-backed implementation was
//! unusable because of that. Industry standard for developer-tier CLIs
//! is the file-based approach.
//!
//! ### Threat model and known gaps
//!
//! In scope: prevent accidental on-disk credential leakage to **other
//! users** (mode 0600), prevent path traversal via profile names,
//! redact secrets from `Debug`, fail-safe on partial writes.
//!
//! Out of scope (deferred — single-user desktop app):
//!
//!  * Any in-process attacker running as the same user can read both
//!    `profiles.json` and `secrets.json`. Same threat profile as
//!    `~/.aws/credentials`.
//!  * Cross-process race on `secrets.json` / `profiles.json`. Two
//!    Kapture instances writing concurrently can lose a save. We do
//!    not take an OS-level file lock; the Tauri identity guard usually
//!    prevents two app instances anyway.
//!  * Tauri capability scoping per command. All profile commands are
//!    exposed via the default capability. Useful only when we
//!    introduce additional webviews / plugins.

use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use parking_lot::Mutex;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::warn;

const PROFILES_FILE: &str = "profiles.json";
const SECRETS_FILE: &str = "secrets.json";
const SECRETS_VERSION: u32 = 1;
/// Cap the profile name length so a pathological JSON entry name
/// can't be produced. 128 chars is generous for human-friendly labels.
const MAX_NAME_LEN: usize = 128;

#[derive(Debug, Error)]
pub enum ProfileError {
    #[error("profile store I/O: {0}")]
    Io(#[from] std::io::Error),

    #[error("profile store JSON: {0}")]
    Json(#[from] serde_json::Error),

    #[error("profile name must be non-empty")]
    EmptyName,

    #[error("profile name `{0}` contains invalid characters (no `/`, `\\`, `:`, NUL, `.`, `..`)")]
    InvalidName(String),

    #[error("unknown profile `{0}`")]
    Unknown(String),
}

/// Public, password-free shape exposed in lists.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ProfileMetadata {
    pub name: String,
    pub bootstrap_servers: String,
    /// Topic regex (librdkafka-style; leading `^` required). `None` means
    /// the default pattern (every non-internal topic) — the field is
    /// optional for forward-compat with simpler future profiles.
    #[serde(default)]
    pub topic_pattern: Option<String>,
    /// `null` when the profile does not use a Schema Registry.
    pub schema_registry_url: Option<String>,
    /// `None` for PLAINTEXT.
    pub auth: Option<AuthMetadata>,
    pub from_beginning: bool,
    /// Proxy-mode upstream TLS settings. `None` when the saved profile
    /// targeted a plaintext upstream. Distinct from `auth.tls`, which
    /// tracks legacy client-mode mTLS material.
    #[serde(default)]
    pub upstream_tls: Option<UpstreamTlsMetadata>,
    /// Proxy-mode upstream SASL settings (no password — that lives in
    /// `secrets.json` under `<name>::proxy-sasl`).
    #[serde(default)]
    pub upstream_sasl: Option<UpstreamSaslMetadata>,
}

/// Proxy-mode upstream TLS settings, mirrored to JSON. Paths are stored
/// in cleartext; there is no key file in proxy mode (the proxy presents
/// no client cert), so no secret entry is needed.
#[derive(Debug, Default, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpstreamTlsMetadata {
    /// SNI / cert hostname. Empty string means "derive from the
    /// bootstrap host" — preserved as-is so a load round-trips.
    #[serde(default)]
    pub server_name: String,
    pub ca_path: Option<String>,
    #[serde(default)]
    pub skip_hostname_verification: bool,
}

/// Proxy-mode upstream SASL settings, mirrored to JSON. The password
/// (when present) lives in `secrets.json` at `<name>::proxy-sasl`;
/// `has_password` lets the UI show a "saved" indicator without
/// resolving the secret.
#[derive(Debug, Default, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpstreamSaslMetadata {
    /// `"PLAIN"`, `"SCRAM-SHA-256"`, `"SCRAM-SHA-512"`.
    pub mechanism: String,
    pub username: String,
    #[serde(default)]
    pub has_password: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AuthMetadata {
    /// "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512".
    pub mechanism: String,
    pub username: String,
    pub use_tls: bool,
    /// `true` when a password is stored in `secrets.json` for this
    /// profile. Frontend uses this to render a "saved" indicator.
    #[serde(default)]
    pub has_password: bool,
    /// Optional TLS / mTLS material. Paths are stored in cleartext;
    /// the key password (if any) lives in `secrets.json` alongside
    /// the SASL password.
    #[serde(default)]
    pub tls: Option<TlsMetadata>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TlsMetadata {
    pub ca_path: Option<String>,
    pub cert_path: Option<String>,
    pub key_path: Option<String>,
    /// `true` when a TLS key password is stored in `secrets.json`
    /// for this profile (under a separate slot).
    #[serde(default)]
    pub has_key_password: bool,
}

/// Full profile, secrets resolved from the file store.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LoadedProfile {
    #[serde(flatten)]
    pub meta: ProfileMetadata,
    /// SASL password (legacy client-mode auth) — `None` when none stored.
    pub password: Option<String>,
    /// TLS key password (legacy client-mode mTLS) — `None` when none stored.
    pub key_password: Option<String>,
    /// Proxy-mode upstream SASL password — `None` when none stored.
    /// Sourced from `secrets.json` `<name>::proxy-sasl` on load.
    pub upstream_sasl_password: Option<String>,
}

impl std::fmt::Debug for LoadedProfile {
    /// Redact secrets so accidental debug output cannot leak them.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoadedProfile")
            .field("meta", &self.meta)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field(
                "key_password",
                &self.key_password.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "upstream_sasl_password",
                &self.upstream_sasl_password.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

/// Snapshot of all profiles on disk. Serialised as JSON.
#[derive(Debug, Default, Serialize, Deserialize)]
struct ProfilesFile {
    #[serde(default)]
    profiles: BTreeMap<String, ProfileMetadata>,
}

/// Pluggable secret storage so tests can use an in-memory fake without
/// hitting the filesystem. Production wires up [`FileSecretStore`].
pub trait SecretStore: Send + Sync + std::fmt::Debug {
    fn get(&self, profile: &str, kind: &str) -> Option<String>;
    fn set(&self, profile: &str, kind: &str, secret: &str);
    fn delete(&self, profile: &str, kind: &str);
}

/// `secrets.json` on-disk shape.
///
/// Keys in `entries` are `"<profile>::<kind>"` so a single map suffices
/// for SASL + TLS-key + proxy-SASL slots without nested objects. The
/// `version` field lets future migrations distinguish layouts.
#[derive(Debug, Default, Serialize, Deserialize)]
struct SecretsFile {
    version: u32,
    #[serde(default)]
    entries: BTreeMap<String, String>,
}

/// Production secret store: a JSON file written with mode `0600` on
/// Unix. On Windows the file inherits parent ACLs (matches gcloud /
/// gh CLI / vercel / aws — none of them tighten Windows ACLs either).
#[derive(Debug)]
pub struct FileSecretStore {
    path: PathBuf,
    inner: Mutex<SecretsFile>,
}

impl FileSecretStore {
    /// Open (or create) the secrets store at `<config_dir>/secrets.json`.
    /// On corruption (parse error, partial write, anything that isn't
    /// `NotFound`), log a warn and start with an empty map. Losing
    /// passwords is strictly better than crashing the app at startup.
    pub fn open(config_dir: &Path) -> Self {
        let path = config_dir.join(SECRETS_FILE);
        let inner = match fs::read(&path) {
            Ok(bytes) => {
                #[cfg(unix)]
                narrow_existing_file(&path);
                serde_json::from_slice::<SecretsFile>(&bytes).unwrap_or_else(|err| {
                    warn!(error = %err, "secrets.json malformed; starting empty");
                    SecretsFile {
                        version: SECRETS_VERSION,
                        entries: BTreeMap::new(),
                    }
                })
            }
            Err(err) if err.kind() == ErrorKind::NotFound => SecretsFile {
                version: SECRETS_VERSION,
                entries: BTreeMap::new(),
            },
            Err(err) => {
                warn!(error = %err, "secrets.json read failed; starting empty");
                SecretsFile {
                    version: SECRETS_VERSION,
                    entries: BTreeMap::new(),
                }
            }
        };
        Self {
            path,
            inner: Mutex::new(inner),
        }
    }

    fn flush(&self, file: &SecretsFile) {
        // Failure to persist secrets must not crash the app or block
        // the JSON metadata write that already happened. Worst case:
        // user re-enters the password next session.
        if let Err(err) = write_secrets_atomic(&self.path, file) {
            warn!(error = %err, "secrets.json write failed");
        }
    }
}

fn entry_key(profile: &str, kind: &str) -> String {
    format!("{profile}::{kind}")
}

impl SecretStore for FileSecretStore {
    fn get(&self, profile: &str, kind: &str) -> Option<String> {
        self.inner
            .lock()
            .entries
            .get(&entry_key(profile, kind))
            .cloned()
    }

    fn set(&self, profile: &str, kind: &str, secret: &str) {
        let snapshot = {
            let mut guard = self.inner.lock();
            guard
                .entries
                .insert(entry_key(profile, kind), secret.to_owned());
            SecretsFile {
                version: SECRETS_VERSION,
                entries: guard.entries.clone(),
            }
        };
        self.flush(&snapshot);
    }

    fn delete(&self, profile: &str, kind: &str) {
        let snapshot = {
            let mut guard = self.inner.lock();
            if guard.entries.remove(&entry_key(profile, kind)).is_none() {
                return;
            }
            SecretsFile {
                version: SECRETS_VERSION,
                entries: guard.entries.clone(),
            }
        };
        self.flush(&snapshot);
    }
}

#[derive(Debug)]
pub struct ProfileStore {
    path: PathBuf,
    inner: Mutex<ProfilesFile>,
    secrets: Box<dyn SecretStore>,
}

impl ProfileStore {
    /// Open (or create) the profiles store at `<config_dir>/profiles.json`,
    /// backed by a `FileSecretStore` at `<config_dir>/secrets.json`.
    pub fn open(config_dir: PathBuf) -> Result<Self, ProfileError> {
        // An error here means we won't be able to read/write — surface it.
        private_dir(&config_dir)?;
        let secrets = FileSecretStore::open(&config_dir);
        Self::with_secret_store(config_dir, Box::new(secrets))
    }

    /// Constructor that lets tests inject an in-memory secret store.
    pub fn with_secret_store(
        config_dir: PathBuf,
        secrets: Box<dyn SecretStore>,
    ) -> Result<Self, ProfileError> {
        let path = config_dir.join(PROFILES_FILE);
        let inner = match fs::read(&path) {
            Ok(bytes) => {
                #[cfg(unix)]
                narrow_existing_file(&path);
                serde_json::from_slice(&bytes).unwrap_or_else(|err| {
                    warn!(error = %err, "profiles.json malformed; starting empty");
                    ProfilesFile::default()
                })
            }
            Err(err) if err.kind() == ErrorKind::NotFound => ProfilesFile::default(),
            Err(err) => return Err(err.into()),
        };
        if let Some(parent) = path.parent() {
            private_dir(parent)?;
        }
        Ok(Self {
            path,
            inner: Mutex::new(inner),
            secrets,
        })
    }

    pub fn list(&self) -> Vec<ProfileMetadata> {
        self.inner.lock().profiles.values().cloned().collect()
    }

    pub fn load(&self, name: &str) -> Result<LoadedProfile, ProfileError> {
        let meta = self
            .inner
            .lock()
            .profiles
            .get(name)
            .cloned()
            .ok_or_else(|| ProfileError::Unknown(name.to_owned()))?;
        let password = if meta.auth.as_ref().is_some_and(|a| a.has_password) {
            self.secrets.get(name, KEY_SASL)
        } else {
            None
        };
        let key_password = if meta
            .auth
            .as_ref()
            .and_then(|a| a.tls.as_ref())
            .is_some_and(|t| t.has_key_password)
        {
            self.secrets.get(name, KEY_TLS)
        } else {
            None
        };
        let upstream_sasl_password = if meta.upstream_sasl.as_ref().is_some_and(|s| s.has_password)
        {
            self.secrets.get(name, KEY_PROXY_SASL)
        } else {
            None
        };
        Ok(LoadedProfile {
            meta,
            password,
            key_password,
            upstream_sasl_password,
        })
    }

    pub fn save(
        &self,
        mut meta: ProfileMetadata,
        password: Option<String>,
        key_password: Option<String>,
        upstream_sasl_password: Option<String>,
    ) -> Result<ProfileMetadata, ProfileError> {
        let trimmed = meta.name.trim().to_owned();
        if trimmed.is_empty() {
            return Err(ProfileError::EmptyName);
        }
        // Defence in depth: forbid path-traversal-ish names so the
        // profile name (used as a JSON key AND as a secrets-file key
        // suffix) cannot collide with another profile's slot or
        // confuse downstream tooling that treats it as a path.
        if trimmed.contains(['/', '\\', '\0', ':']) || trimmed == "." || trimmed == ".." {
            return Err(ProfileError::InvalidName(trimmed));
        }
        if trimmed.chars().count() > MAX_NAME_LEN {
            return Err(ProfileError::InvalidName(format!(
                "{trimmed} (max {MAX_NAME_LEN} chars)"
            )));
        }
        trimmed.clone_into(&mut meta.name);

        // 1) Persist the JSON file FIRST, with the new metadata that
        //    optimistically reflects whether we'll write a secret
        //    entry. If that file write fails, the secrets file has
        //    not been touched yet — no orphans.
        if let Some(auth) = &mut meta.auth {
            auth.has_password = matches!(&password, Some(secret) if !secret.is_empty());
            if let Some(tls) = &mut auth.tls {
                tls.has_key_password = matches!(&key_password, Some(secret) if !secret.is_empty());
            }
        }
        if let Some(sasl) = &mut meta.upstream_sasl {
            sasl.has_password =
                matches!(&upstream_sasl_password, Some(secret) if !secret.is_empty());
        }
        let snapshot = {
            let mut guard = self.inner.lock();
            guard.profiles.insert(trimmed.clone(), meta.clone());
            ProfilesFile {
                profiles: guard.profiles.clone(),
            }
        };
        write_atomic(&self.path, &snapshot)?;

        // 2) Sync secrets. `FileSecretStore` swallows IO errors
        //    internally (warns on failure) so we never abort a
        //    metadata save because of a secrets-file glitch.
        if let Some(auth) = &meta.auth {
            sync_secret(
                self.secrets.as_ref(),
                &trimmed,
                KEY_SASL,
                password,
                auth.has_password,
            );
            if let Some(tls) = &auth.tls {
                sync_secret(
                    self.secrets.as_ref(),
                    &trimmed,
                    KEY_TLS,
                    key_password,
                    tls.has_key_password,
                );
            } else {
                self.secrets.delete(&trimmed, KEY_TLS);
            }
        } else {
            self.secrets.delete(&trimmed, KEY_SASL);
            self.secrets.delete(&trimmed, KEY_TLS);
        }
        if let Some(sasl) = &meta.upstream_sasl {
            sync_secret(
                self.secrets.as_ref(),
                &trimmed,
                KEY_PROXY_SASL,
                upstream_sasl_password,
                sasl.has_password,
            );
        } else {
            self.secrets.delete(&trimmed, KEY_PROXY_SASL);
        }
        Ok(meta)
    }

    pub fn delete(&self, name: &str) -> Result<(), ProfileError> {
        let snapshot = {
            let mut guard = self.inner.lock();
            if guard.profiles.remove(name).is_none() {
                return Err(ProfileError::Unknown(name.to_owned()));
            }
            ProfilesFile {
                profiles: guard.profiles.clone(),
            }
        };
        write_atomic(&self.path, &snapshot)?;
        // Best-effort secret cleanup; an empty secrets file is fine.
        self.secrets.delete(name, KEY_SASL);
        self.secrets.delete(name, KEY_TLS);
        self.secrets.delete(name, KEY_PROXY_SASL);
        Ok(())
    }
}

/// Secret slot suffixes — kept short so the on-disk key stays close
/// to the profile name.
const KEY_SASL: &str = "sasl";
const KEY_TLS: &str = "tls-key";
/// Proxy-mode upstream SASL password. Distinct from `KEY_SASL` so a
/// profile that ever held legacy client-mode auth doesn't collide
/// with proxy-mode auth on the same name.
const KEY_PROXY_SASL: &str = "proxy-sasl";

/// Atomically replace `path` with `file`'s JSON serialisation.
///
/// On Unix, `rename(2)` is atomic on the same filesystem — readers
/// see either the old file or the new one, never a partial write.
///
/// On Windows since Rust 1.81, `std::fs::rename` calls `MoveFileExW`
/// with `MOVEFILE_REPLACE_EXISTING`, which is also atomic for files
/// on the same volume; we don't run on older Rusts (MSRV 1.82). The
/// destination *file* may exist; only existing *directories* would
/// fail.
///
/// The temp file is one this call created (`replace_owner_only`), on
/// Unix `0600` from the start, so neither it nor the final file is
/// ever readable by another user, and it is `fsync`ed so a crash
/// between the rename and the next disk flush still leaves a
/// fully-written file on disk.
fn write_atomic(path: &Path, file: &ProfilesFile) -> Result<(), ProfileError> {
    let bytes = serde_json::to_vec_pretty(file)?;
    write_atomic_bytes(path, &bytes)
}

fn write_secrets_atomic(path: &Path, file: &SecretsFile) -> Result<(), ProfileError> {
    let bytes = serde_json::to_vec_pretty(file)?;
    write_atomic_bytes(path, &bytes)
}

fn write_atomic_bytes(path: &Path, bytes: &[u8]) -> Result<(), ProfileError> {
    if let Some(parent) = path.parent() {
        private_dir(parent)?;
    }
    let tmp = path.with_extension("tmp");
    {
        let mut handle = replace_owner_only(&tmp)?;
        std::io::Write::write_all(&mut handle, bytes)?;
        handle.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    Ok(())
}

/// Create the file that will hold a secret, and fail if anything is at
/// `path` already.
///
/// `create_new` is `O_CREAT | O_EXCL`: it does not open an existing
/// file, whose mode and whose descriptors held by other processes the
/// secret would inherit, and it does not follow a link, dangling or
/// not, to write where it points. On Unix the file is `0600` from the
/// call that creates it, so there is no moment at which another user
/// can open it. Windows relies on the per-user config directory ACLs.
pub fn create_owner_only(path: &Path) -> std::io::Result<fs::File> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

/// [`create_owner_only`] after removing what is at `path`: the link
/// itself if it is one, never what it points to. If something is put
/// back in between, the creation fails and nothing is written.
pub fn replace_owner_only(path: &Path) -> std::io::Result<fs::File> {
    match fs::remove_file(path) {
        Ok(()) => {}
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => return Err(err),
    }
    create_owner_only(path)
}

/// Create the config directory (and any missing parent) for the
/// current user only, and narrow one found with wider permissions.
///
/// Failing to narrow an existing directory is logged, not fatal: the
/// files inside carry their own `0600`, and a filesystem that cannot
/// express permissions must not keep the app from starting.
pub fn private_dir(dir: &Path) -> std::io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(dir)?;
    #[cfg(unix)]
    if let Err(err) = restrict_to_owner(dir, 0o700) {
        warn!(dir = %dir.display(), error = %err, "could not restrict the config directory to its owner");
    }
    Ok(())
}

/// Set `path` to `mode` when group or others have any access to it.
#[cfg(unix)]
pub fn restrict_to_owner(path: &Path, mode: u32) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    if fs::metadata(path)?.permissions().mode() & 0o077 != 0 {
        fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
    }
    Ok(())
}

/// Narrow a profile or secrets file written by an earlier build,
/// restored from a backup or copied by hand. Best effort: the next save
/// replaces the file with one created `0600` anyway.
#[cfg(unix)]
fn narrow_existing_file(path: &Path) {
    if let Err(err) = restrict_to_owner(path, 0o600) {
        warn!(path = %path.display(), error = %err, "could not restrict the file to its owner");
    }
}

/// Write or clear a single secret slot. The store impl decides how to
/// surface persistence errors (the production `FileSecretStore` warns
/// internally — a secret-file glitch must not block the JSON save
/// that already succeeded).
fn sync_secret(
    store: &dyn SecretStore,
    profile: &str,
    kind: &str,
    secret: Option<String>,
    expected_present: bool,
) {
    if expected_present {
        let value = secret.unwrap_or_default();
        store.set(profile, kind, &value);
    } else {
        store.delete(profile, kind);
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use parking_lot::Mutex as PlMutex;
    use std::collections::HashMap;
    use std::sync::Arc;
    use tempfile::TempDir;

    /// Process-local in-memory secret store for tests that round-trip
    /// secrets through `ProfileStore::save` / `load` without touching
    /// disk. Each test gets a fresh instance.
    #[derive(Debug, Default)]
    struct MemoryStore {
        inner: Arc<PlMutex<HashMap<String, String>>>,
    }

    impl MemoryStore {
        fn new() -> Self {
            Self::default()
        }
    }

    impl SecretStore for MemoryStore {
        fn get(&self, profile: &str, kind: &str) -> Option<String> {
            self.inner.lock().get(&entry_key(profile, kind)).cloned()
        }
        fn set(&self, profile: &str, kind: &str, secret: &str) {
            self.inner
                .lock()
                .insert(entry_key(profile, kind), secret.to_owned());
        }
        fn delete(&self, profile: &str, kind: &str) {
            self.inner.lock().remove(&entry_key(profile, kind));
        }
    }

    fn meta(name: &str) -> ProfileMetadata {
        ProfileMetadata {
            name: name.to_owned(),
            bootstrap_servers: "localhost:19092".to_owned(),
            topic_pattern: Some("^orders\\..*".to_owned()),
            schema_registry_url: None,
            auth: None,
            from_beginning: true,
            upstream_tls: None,
            upstream_sasl: None,
        }
    }

    fn store_with_memory_secrets(dir: &TempDir) -> ProfileStore {
        ProfileStore::with_secret_store(dir.path().to_path_buf(), Box::new(MemoryStore::new()))
            .unwrap()
    }

    /// Save / list / delete the *metadata* without touching secrets.
    #[test]
    fn metadata_roundtrip() {
        let dir = TempDir::new().unwrap();
        let store = store_with_memory_secrets(&dir);
        store.save(meta("local"), None, None, None).unwrap();
        store.save(meta("staging"), None, None, None).unwrap();
        let names: Vec<_> = store.list().into_iter().map(|p| p.name).collect();
        assert_eq!(names, vec!["local", "staging"]);
        store.delete("local").unwrap();
        let names: Vec<_> = store.list().into_iter().map(|p| p.name).collect();
        assert_eq!(names, vec!["staging"]);
    }

    #[test]
    fn rejects_empty_name() {
        let dir = TempDir::new().unwrap();
        let store = store_with_memory_secrets(&dir);
        let mut m = meta("");
        m.name = "   ".into();
        assert!(matches!(
            store.save(m, None, None, None),
            Err(ProfileError::EmptyName)
        ));
    }

    #[test]
    fn rejects_invalid_name_chars() {
        let dir = TempDir::new().unwrap();
        let store = store_with_memory_secrets(&dir);
        for bad in ["a/b", "a\\b", "a:b", "a\0b", ".", ".."] {
            let m = meta(bad);
            assert!(
                matches!(
                    store.save(m, None, None, None),
                    Err(ProfileError::InvalidName(_))
                ),
                "name `{bad}` should be rejected"
            );
        }
    }

    #[test]
    fn unknown_profile() {
        let dir = TempDir::new().unwrap();
        let store = store_with_memory_secrets(&dir);
        assert!(matches!(store.load("nope"), Err(ProfileError::Unknown(_))));
        assert!(matches!(
            store.delete("nope"),
            Err(ProfileError::Unknown(_))
        ));
    }

    /// JSON round-trip for the proxy-mode TLS+SASL fields.
    #[test]
    fn proxy_metadata_roundtrip_via_json() {
        let m = ProfileMetadata {
            name: "cc".to_owned(),
            bootstrap_servers: "broker.eu.confluent.cloud:9092".to_owned(),
            topic_pattern: None,
            schema_registry_url: None,
            auth: None,
            from_beginning: false,
            upstream_tls: Some(UpstreamTlsMetadata {
                server_name: "broker.eu.confluent.cloud".to_owned(),
                ca_path: Some("/etc/ssl/cc-ca.pem".to_owned()),
                skip_hostname_verification: false,
            }),
            upstream_sasl: Some(UpstreamSaslMetadata {
                mechanism: "SCRAM-SHA-256".to_owned(),
                username: "alice".to_owned(),
                has_password: true,
            }),
        };
        let json = serde_json::to_string(&m).unwrap();
        let back: ProfileMetadata = serde_json::from_str(&json).unwrap();
        assert_eq!(
            back.upstream_tls.as_ref().unwrap().server_name,
            m.upstream_tls.as_ref().unwrap().server_name
        );
        assert_eq!(
            back.upstream_tls.as_ref().unwrap().ca_path,
            m.upstream_tls.as_ref().unwrap().ca_path
        );
        assert!(
            !back
                .upstream_tls
                .as_ref()
                .unwrap()
                .skip_hostname_verification
        );
        let s = back.upstream_sasl.as_ref().unwrap();
        assert_eq!(s.mechanism, "SCRAM-SHA-256");
        assert_eq!(s.username, "alice");
        assert!(s.has_password);
    }

    /// Old profiles on disk pre-date the proxy fields. They MUST
    /// deserialise with `upstream_tls = None` / `upstream_sasl = None`
    /// — `#[serde(default)]` is the contract.
    #[test]
    fn legacy_profile_json_decodes_with_none_proxy_fields() {
        let legacy = r#"{
            "name": "legacy",
            "bootstrapServers": "localhost:9092",
            "topicPattern": null,
            "schemaRegistryUrl": null,
            "auth": null,
            "fromBeginning": false
        }"#;
        let m: ProfileMetadata = serde_json::from_str(legacy).unwrap();
        assert_eq!(m.name, "legacy");
        assert!(m.upstream_tls.is_none());
        assert!(m.upstream_sasl.is_none());
    }

    /// Round-trip a proxy-mode SASL password through save → load using
    /// the in-memory secret store.
    #[test]
    fn proxy_sasl_password_roundtrip_via_memory_store() {
        let dir = TempDir::new().unwrap();
        let store = store_with_memory_secrets(&dir);
        let mut m = meta("kc-mock");
        m.upstream_sasl = Some(UpstreamSaslMetadata {
            mechanism: "SCRAM-SHA-512".to_owned(),
            username: "alice".to_owned(),
            has_password: false, // overwritten by save
        });
        let secret = "hunter2".to_owned();
        let saved = store.save(m, None, None, Some(secret.clone())).unwrap();
        assert!(saved.upstream_sasl.as_ref().unwrap().has_password);

        let loaded = store.load("kc-mock").unwrap();
        assert_eq!(
            loaded.upstream_sasl_password.as_deref(),
            Some(secret.as_str())
        );
        assert_eq!(
            loaded.meta.upstream_sasl.as_ref().unwrap().username,
            "alice"
        );
    }

    /// Saving a profile with proxy SASL+TLS metadata persists the
    /// fields (sans secrets) through the on-disk JSON file.
    #[test]
    fn save_persists_proxy_tls_and_sasl_metadata() {
        let dir = TempDir::new().unwrap();
        let store = store_with_memory_secrets(&dir);
        let mut m = meta("cc");
        m.upstream_tls = Some(UpstreamTlsMetadata {
            server_name: String::new(),
            ca_path: Some("/tmp/ca.pem".to_owned()),
            skip_hostname_verification: true,
        });
        m.upstream_sasl = Some(UpstreamSaslMetadata {
            mechanism: "PLAIN".to_owned(),
            username: "bob".to_owned(),
            has_password: false,
        });
        let saved = store.save(m, None, None, None).unwrap();
        assert!(saved.upstream_tls.is_some());
        let tls = saved.upstream_tls.as_ref().unwrap();
        assert_eq!(tls.ca_path.as_deref(), Some("/tmp/ca.pem"));
        assert!(tls.skip_hostname_verification);
        let sasl = saved.upstream_sasl.as_ref().unwrap();
        assert_eq!(sasl.mechanism, "PLAIN");
        assert_eq!(sasl.username, "bob");
        assert!(!sasl.has_password);

        // Reopen from disk, in-memory secrets are gone but metadata
        // is durable.
        drop(store);
        let store = store_with_memory_secrets(&dir);
        let listed = store.list();
        let p = listed.iter().find(|p| p.name == "cc").unwrap();
        assert_eq!(
            p.upstream_tls.as_ref().unwrap().ca_path.as_deref(),
            Some("/tmp/ca.pem")
        );
        assert_eq!(p.upstream_sasl.as_ref().unwrap().username, "bob");
    }

    /// `FileSecretStore` round-trips a secret across reopens and
    /// writes the file with mode 0600 on Unix.
    #[test]
    fn file_secret_store_persists_across_reopen_and_chmods_0600() {
        let dir = TempDir::new().unwrap();
        let secrets_path = dir.path().join(SECRETS_FILE);
        {
            let store = FileSecretStore::open(dir.path());
            store.set("p", KEY_PROXY_SASL, "hunter2");
            assert_eq!(store.get("p", KEY_PROXY_SASL).as_deref(), Some("hunter2"));
        }
        // Reopen and confirm persistence.
        {
            let store = FileSecretStore::open(dir.path());
            assert_eq!(store.get("p", KEY_PROXY_SASL).as_deref(), Some("hunter2"));
            store.delete("p", KEY_PROXY_SASL);
            assert!(store.get("p", KEY_PROXY_SASL).is_none());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&secrets_path).unwrap().permissions().mode();
            // Mask off the file-type bits; keep the perm bits.
            assert_eq!(
                mode & 0o777,
                0o600,
                "secrets.json must be mode 0600, got {:o}",
                mode & 0o777
            );
        }
        // Reference the path so the variable isn't unused on non-Unix.
        let _ = secrets_path;
    }

    /// Corrupted `secrets.json` must not crash; the store starts empty.
    #[test]
    fn file_secret_store_recovers_from_corruption() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join(SECRETS_FILE);
        fs::write(&path, b"{not valid json").unwrap();
        let store = FileSecretStore::open(dir.path());
        assert!(store.get("p", KEY_PROXY_SASL).is_none());
        // Writes still work after recovery.
        store.set("p", KEY_PROXY_SASL, "x");
        assert_eq!(store.get("p", KEY_PROXY_SASL).as_deref(), Some("x"));
    }

    /// `ProfileStore::open` end-to-end: real `FileSecretStore`, real
    /// JSON round-trip on disk.
    #[test]
    fn profile_store_open_with_file_backend_roundtrips_secret() {
        let dir = TempDir::new().unwrap();
        let store = ProfileStore::open(dir.path().to_path_buf()).unwrap();
        let mut m = meta("disk");
        m.upstream_sasl = Some(UpstreamSaslMetadata {
            mechanism: "PLAIN".to_owned(),
            username: "u".to_owned(),
            has_password: false,
        });
        store
            .save(m, None, None, Some("topsecret".to_owned()))
            .unwrap();
        drop(store);

        let store = ProfileStore::open(dir.path().to_path_buf()).unwrap();
        let loaded = store.load("disk").unwrap();
        assert_eq!(loaded.upstream_sasl_password.as_deref(), Some("topsecret"));
    }

    // ── Secrets at rest ──────────────────────────────────────────────

    #[cfg(unix)]
    fn mode_of(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[cfg(unix)]
    fn set_mode(path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }

    /// A test that looks for `0600` at creation proves nothing under a
    /// umask that masks group and others already. It says so rather
    /// than pass.
    #[cfg(unix)]
    fn assert_the_umask_lets_a_wide_mode_show(dir: &Path) {
        let control = dir.join("umask-control");
        fs::write(&control, b"").unwrap();
        assert_ne!(
            mode_of(&control) & 0o077,
            0,
            "this process's umask hides group and other bits: \
             a file created with no mode of its own would look private too"
        );
        fs::remove_file(&control).unwrap();
    }

    /// The file a secret goes into is private from the call that
    /// creates it, not from a `chmod` that comes after the bytes.
    #[cfg(unix)]
    #[test]
    fn secret_file_is_owner_only_before_anything_is_written() {
        let dir = TempDir::new().unwrap();
        assert_the_umask_lets_a_wide_mode_show(dir.path());
        let path = dir.path().join("secret");

        let file = create_owner_only(&path).unwrap();

        assert_eq!(mode_of(&path), 0o600);
        assert_eq!(file.metadata().unwrap().len(), 0);
    }

    /// `create_owner_only` never opens what is there already: not a
    /// file, whose mode and open descriptors the secret would inherit,
    /// and not a link, which it would follow.
    #[cfg(unix)]
    #[test]
    fn secret_file_is_never_opened_over_something_that_exists() {
        let dir = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        let target = outside.path().join("target");
        let absent = outside.path().join("absent");
        fs::write(&target, b"kept").unwrap();
        let existing = dir.path().join("existing");
        fs::write(&existing, b"kept").unwrap();
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let dangling = dir.path().join("dangling");
        std::os::unix::fs::symlink(&absent, &dangling).unwrap();

        for path in [&existing, &link, &dangling] {
            let refused = create_owner_only(path).map(drop);

            assert_eq!(
                refused.map_err(|err| err.kind()),
                Err(ErrorKind::AlreadyExists),
                "{}",
                path.display()
            );
        }
        assert_eq!(fs::read(&existing).unwrap(), b"kept");
        assert_eq!(fs::read(&target).unwrap(), b"kept");
        assert!(!absent.exists());
    }

    /// A `secrets.tmp` left behind with a wide mode keeps that mode
    /// through `open`; it must be narrowed before a secret goes in.
    #[cfg(unix)]
    #[test]
    fn stale_wide_secrets_tmp_does_not_widen_the_saved_file() {
        let dir = TempDir::new().unwrap();
        let tmp_path = dir.path().join("secrets.tmp");
        fs::write(&tmp_path, b"stale").unwrap();
        set_mode(&tmp_path, 0o644);

        let store = FileSecretStore::open(dir.path());
        store.set("prod", KEY_PROXY_SASL, "fixture-Passw0rd");

        assert_eq!(mode_of(&dir.path().join(SECRETS_FILE)), 0o600);
    }

    /// A `secrets.tmp` left behind readable by others may be open in
    /// another process already. The save must not write into that
    /// file: a descriptor opened before reads the passwords after.
    #[cfg(unix)]
    #[test]
    fn stale_secrets_tmp_is_replaced_not_reused() {
        use std::io::Read;

        let dir = TempDir::new().unwrap();
        let tmp_path = dir.path().join("secrets.tmp");
        fs::write(&tmp_path, b"stale").unwrap();
        set_mode(&tmp_path, 0o644);
        let mut opened_before = fs::File::open(&tmp_path).unwrap();

        let store = FileSecretStore::open(dir.path());
        store.set("prod", KEY_PROXY_SASL, "fixture-Passw0rd");

        let mut seen = String::new();
        opened_before.read_to_string(&mut seen).unwrap();
        assert_eq!(
            seen, "stale",
            "a descriptor opened on the stale secrets.tmp reads what was saved"
        );
        let saved = fs::read_to_string(dir.path().join(SECRETS_FILE)).unwrap();
        assert!(saved.contains("fixture-Passw0rd"));
    }

    /// A `secrets.tmp` that is a link must not send the passwords
    /// where it points, whether that file exists or not.
    #[cfg(unix)]
    #[test]
    fn secrets_tmp_left_as_a_link_is_not_followed() {
        for target_exists in [true, false] {
            let dir = TempDir::new().unwrap();
            let outside = TempDir::new().unwrap();
            let target = outside.path().join("readable-by-all");
            if target_exists {
                fs::write(&target, b"untouched").unwrap();
                set_mode(&target, 0o644);
            }
            std::os::unix::fs::symlink(&target, dir.path().join("secrets.tmp")).unwrap();

            let store = FileSecretStore::open(dir.path());
            store.set("prod", KEY_PROXY_SASL, "fixture-Passw0rd");

            if target_exists {
                assert_eq!(
                    fs::read(&target).unwrap(),
                    b"untouched",
                    "the passwords were written through the link"
                );
                assert_eq!(mode_of(&target), 0o644);
            } else {
                assert!(
                    !target.exists(),
                    "the passwords were written where the link pointed"
                );
            }
            let saved = dir.path().join(SECRETS_FILE);
            assert!(fs::symlink_metadata(&saved).unwrap().file_type().is_file());
            assert!(fs::read_to_string(&saved)
                .unwrap()
                .contains("fixture-Passw0rd"));
            assert_eq!(mode_of(&saved), 0o600);
        }
    }

    /// Files written by an earlier build, restored from a backup or
    /// copied by hand may be readable by others.
    #[cfg(unix)]
    #[test]
    fn existing_files_with_lax_permissions_are_tightened_on_open() {
        let dir = TempDir::new().unwrap();
        let secrets_path = dir.path().join(SECRETS_FILE);
        let profiles_path = dir.path().join(PROFILES_FILE);
        fs::write(
            &secrets_path,
            br#"{"version":1,"entries":{"prod::proxy-sasl":"fixture-Passw0rd"}}"#,
        )
        .unwrap();
        fs::write(&profiles_path, br#"{"profiles":{}}"#).unwrap();
        set_mode(&secrets_path, 0o644);
        set_mode(&profiles_path, 0o644);

        let store = ProfileStore::open(dir.path().to_path_buf()).unwrap();

        assert_eq!(mode_of(&secrets_path), 0o600);
        assert_eq!(mode_of(&profiles_path), 0o600);
        // Tightened, not discarded.
        assert_eq!(
            store.secrets.get("prod", KEY_PROXY_SASL).as_deref(),
            Some("fixture-Passw0rd")
        );
    }

    #[cfg(unix)]
    #[test]
    fn config_dir_is_private_whether_created_or_found() {
        let root = TempDir::new().unwrap();

        let created = root.path().join("fresh").join("io.kapture.app");
        ProfileStore::open(created.clone()).unwrap();
        assert_eq!(mode_of(&created), 0o700);

        let found = root.path().join("existing");
        fs::create_dir(&found).unwrap();
        set_mode(&found, 0o755);
        ProfileStore::open(found.clone()).unwrap();
        assert_eq!(mode_of(&found), 0o700);
    }
}
