use base64::{Engine as _, engine::general_purpose};
use ring::{
    aead::{Aad, CHACHA20_POLY1305, LessSafeKey, NONCE_LEN, Nonce, UnboundKey},
    agreement::{self, EphemeralPrivateKey, UnparsedPublicKey, X25519},
    hkdf::{HKDF_SHA256, KeyType, Salt},
    hmac,
    rand::{SecureRandom, SystemRandom},
};
use std::path::Path;
use taskflow_proto::{CredentialKind, CredentialSecretPayload, TaskFlowError, TaskFlowResult};
use zeroize::{Zeroize, Zeroizing};

pub const MASTER_KEY_LEN: usize = 32;
pub const MASTER_KEY_ID: &str = "v1";
pub const ORCHESTRATOR_TOKEN_PREFIX: &str = "tfo_";

pub struct MasterKey {
    key: [u8; MASTER_KEY_LEN],
}

impl Drop for MasterKey {
    fn drop(&mut self) {
        self.key.zeroize();
    }
}

impl MasterKey {
    pub fn from_bytes(bytes: [u8; MASTER_KEY_LEN]) -> Self {
        Self { key: bytes }
    }

    /// Derives a workspace-scoped orchestrator bearer token using HMAC-SHA256 over the
    /// workspace ID so `"main"` sessions can manage controlled sub-sessions within their own
    /// workspace without possessing the cluster admin token.
    pub fn derive_orchestrator_token(&self, workspace_id: &str) -> String {
        let key = hmac::Key::new(hmac::HMAC_SHA256, &self.key);
        let msg = format!("taskflow-orchestrator:v1:{workspace_id}");
        let tag = hmac::sign(&key, msg.as_bytes());
        format!(
            "{ORCHESTRATOR_TOKEN_PREFIX}{}",
            general_purpose::URL_SAFE_NO_PAD.encode(tag.as_ref())
        )
    }

    /// Verifies a workspace-scoped orchestrator token in constant time.
    pub fn verify_orchestrator_token(&self, workspace_id: &str, candidate: &str) -> bool {
        let trimmed = candidate.trim();
        let raw = trimmed
            .strip_prefix(ORCHESTRATOR_TOKEN_PREFIX)
            .unwrap_or(trimmed);
        let Ok(sig_bytes) = general_purpose::URL_SAFE_NO_PAD.decode(raw) else {
            return false;
        };
        let key = hmac::Key::new(hmac::HMAC_SHA256, &self.key);
        let msg = format!("taskflow-orchestrator:v1:{workspace_id}");
        hmac::verify(&key, msg.as_bytes(), &sig_bytes).is_ok()
    }

    pub fn load_for_database_url(database_url: &str) -> TaskFlowResult<Self> {
        if let Ok(env_val) = std::env::var("TASKFLOW_MASTER_KEY") {
            let env_raw = Zeroizing::new(env_val);
            let trimmed = env_raw.trim();
            if !trimmed.is_empty() {
                let bytes = decode_key_material(trimmed).map_err(|msg| {
                    TaskFlowError::InvalidRequest(format!("invalid TASKFLOW_MASTER_KEY: {msg}"))
                })?;
                return Ok(Self::from_bytes(*bytes));
            }
        }

        let is_memory = database_url == "sqlite::memory:"
            || database_url.contains(":memory:")
            || database_url.contains("mode=memory");
        if is_memory {
            let mut key = Zeroizing::new([0u8; MASTER_KEY_LEN]);
            SystemRandom::new()
                .fill(&mut *key)
                .map_err(|_| TaskFlowError::Internal("rng failure generating master key".into()))?;
            return Ok(Self::from_bytes(*key));
        }

        let raw_path_part = database_url
            .strip_prefix("sqlite://")
            .or_else(|| database_url.strip_prefix("sqlite:"))
            .unwrap_or(database_url)
            .split('?')
            .next()
            .unwrap_or(database_url);
        let stripped_file = raw_path_part.strip_prefix("file:").unwrap_or(raw_path_part);
        #[cfg(windows)]
        let path_part = {
            let bytes = stripped_file.as_bytes();
            if bytes.len() >= 3
                && bytes[0] == b'/'
                && bytes[1].is_ascii_alphabetic()
                && bytes[2] == b':'
            {
                &stripped_file[1..]
            } else {
                stripped_file
            }
        };
        #[cfg(not(windows))]
        let path_part = stripped_file;
        let parent = Path::new(path_part)
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        std::fs::create_dir_all(parent).map_err(|e| {
            TaskFlowError::Internal(format!("failed creating master key dir {:?}: {e}", parent))
        })?;
        let key_path = parent.join("master.key");
        if key_path.exists() {
            return load_existing_key_file(&key_path);
        }

        let mut key = Zeroizing::new([0u8; MASTER_KEY_LEN]);
        SystemRandom::new()
            .fill(&mut *key)
            .map_err(|_| TaskFlowError::Internal("rng failure generating master key".into()))?;
        let encoded = Zeroizing::new(encode_hex(&*key));
        let tmp_path = parent.join(format!("master.key.tmp.{}", uuid::Uuid::new_v4().simple()));
        write_secret_key_file(&tmp_path, encoded.as_bytes())?;

        match std::fs::hard_link(&tmp_path, &key_path) {
            Ok(()) => {
                let _ = std::fs::remove_file(&tmp_path);
                restrict_key_file_permissions(&key_path)?;
                Ok(Self::from_bytes(*key))
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                let _ = std::fs::remove_file(&tmp_path);
                drop(encoded);
                drop(key);
                load_existing_key_file(&key_path)
            }
            Err(e) if e.kind() == std::io::ErrorKind::Unsupported => {
                let _ = std::fs::remove_file(&tmp_path);
                match write_new_key_file_exclusive(&key_path, encoded.as_bytes()) {
                    Ok(()) => Ok(Self::from_bytes(*key)),
                    Err(WriteExclusiveError::AlreadyExists) => load_existing_key_file(&key_path),
                    Err(WriteExclusiveError::Other(err)) => Err(err),
                }
            }
            Err(e) => {
                let _ = std::fs::remove_file(&tmp_path);
                Err(TaskFlowError::Internal(format!(
                    "failed committing master key {:?}: {e}",
                    key_path
                )))
            }
        }
    }

    pub fn encrypt_secret(
        &self,
        credential_id: &str,
        kind: CredentialKind,
        revision: i64,
        payload: &CredentialSecretPayload,
    ) -> TaskFlowResult<(Vec<u8>, Vec<u8>)> {
        let mut nonce_bytes = [0u8; NONCE_LEN];
        SystemRandom::new()
            .fill(&mut nonce_bytes)
            .map_err(|_| TaskFlowError::Internal("rng failure generating AEAD nonce".into()))?;

        let unbound = UnboundKey::new(&CHACHA20_POLY1305, &self.key)
            .map_err(|_| TaskFlowError::Internal("invalid AEAD master key".into()))?;
        let key = LessSafeKey::new(unbound);
        let nonce = Nonce::assume_unique_for_key(nonce_bytes);
        let aad_str = build_aad(credential_id, kind, revision);
        let aad = Aad::from(aad_str.as_bytes());

        let mut plaintext = serde_json::to_vec(payload)
            .map_err(|e| TaskFlowError::Internal(format!("serialize credential failed: {e}")))?;
        if key
            .seal_in_place_append_tag(nonce, aad, &mut plaintext)
            .is_err()
        {
            plaintext.zeroize();
            return Err(TaskFlowError::Internal("AEAD seal failure".into()));
        }
        Ok((nonce_bytes.to_vec(), plaintext))
    }

    pub fn decrypt_secret(
        &self,
        credential_id: &str,
        kind: CredentialKind,
        revision: i64,
        nonce_bytes: &[u8],
        ciphertext: &[u8],
    ) -> TaskFlowResult<CredentialSecretPayload> {
        if nonce_bytes.len() != NONCE_LEN {
            return Err(TaskFlowError::Internal(
                "credential decryption failed: invalid nonce length".into(),
            ));
        }
        let mut nonce_arr = [0u8; NONCE_LEN];
        nonce_arr.copy_from_slice(nonce_bytes);

        let unbound = UnboundKey::new(&CHACHA20_POLY1305, &self.key)
            .map_err(|_| TaskFlowError::Internal("invalid AEAD master key".into()))?;
        let key = LessSafeKey::new(unbound);
        let nonce = Nonce::assume_unique_for_key(nonce_arr);
        let aad_str = build_aad(credential_id, kind, revision);
        let aad = Aad::from(aad_str.as_bytes());

        let mut buf = Zeroizing::new(ciphertext.to_vec());
        let opened = key.open_in_place(nonce, aad, &mut buf).map_err(|_| {
            TaskFlowError::Internal(format!(
                "credential decryption failed for '{credential_id}' (integrity or AAD mismatch)"
            ))
        })?;
        serde_json::from_slice::<CredentialSecretPayload>(opened)
            .map_err(|e| TaskFlowError::Internal(format!("credential payload decode failed: {e}")))
    }

    /// Encrypts an arbitrary secret blob (e.g., Federation Peer Token) using `MasterKey` + random nonce.
    pub fn encrypt_raw_secret(
        &self,
        aad_context: &str,
        plaintext: &[u8],
    ) -> TaskFlowResult<(Vec<u8>, Vec<u8>)> {
        let mut nonce_bytes = [0u8; NONCE_LEN];
        SystemRandom::new()
            .fill(&mut nonce_bytes)
            .map_err(|_| TaskFlowError::Internal("rng failure generating AEAD nonce".into()))?;

        let unbound = UnboundKey::new(&CHACHA20_POLY1305, &self.key)
            .map_err(|_| TaskFlowError::Internal("invalid AEAD master key".into()))?;
        let key = LessSafeKey::new(unbound);
        let nonce = Nonce::assume_unique_for_key(nonce_bytes);
        let aad = Aad::from(aad_context.as_bytes());

        let mut buf = plaintext.to_vec();
        if key.seal_in_place_append_tag(nonce, aad, &mut buf).is_err() {
            buf.zeroize();
            return Err(TaskFlowError::Internal("AEAD seal failure".into()));
        }
        Ok((nonce_bytes.to_vec(), buf))
    }

    /// Decrypts a blob encrypted with `encrypt_raw_secret` into a zeroizing buffer.
    pub fn decrypt_raw_secret(
        &self,
        aad_context: &str,
        nonce_bytes: &[u8],
        ciphertext: &[u8],
    ) -> TaskFlowResult<Zeroizing<Vec<u8>>> {
        if nonce_bytes.len() != NONCE_LEN {
            return Err(TaskFlowError::Internal(
                "secret decryption failed: invalid nonce length".into(),
            ));
        }
        let mut nonce_arr = [0u8; NONCE_LEN];
        nonce_arr.copy_from_slice(nonce_bytes);

        let unbound = UnboundKey::new(&CHACHA20_POLY1305, &self.key)
            .map_err(|_| TaskFlowError::Internal("invalid AEAD master key".into()))?;
        let key = LessSafeKey::new(unbound);
        let nonce = Nonce::assume_unique_for_key(nonce_arr);
        let aad = Aad::from(aad_context.as_bytes());

        let mut buf = Zeroizing::new(ciphertext.to_vec());
        let plain_len = key
            .open_in_place(nonce, aad, &mut buf)
            .map_err(|_| {
                TaskFlowError::Internal(
                    "secret decryption failed (integrity or AAD mismatch)".into(),
                )
            })?
            .len();
        buf.truncate(plain_len);
        Ok(buf)
    }
}

struct FedKeyLen32;

impl KeyType for FedKeyLen32 {
    fn len(&self) -> usize {
        MASTER_KEY_LEN
    }
}

fn decode_b64_flexible(raw: &str, label: &str) -> TaskFlowResult<Vec<u8>> {
    let trimmed = raw.trim();
    general_purpose::URL_SAFE_NO_PAD
        .decode(trimmed)
        .or_else(|_| general_purpose::STANDARD_NO_PAD.decode(trimmed))
        .or_else(|_| general_purpose::STANDARD.decode(trimmed))
        .or_else(|_| general_purpose::URL_SAFE.decode(trimmed))
        .map_err(|_| TaskFlowError::InvalidRequest(format!("invalid base64 encoding for {label}")))
}

/// Ephemeral X25519 key pair generated per on-demand federation channel handshake.
pub struct FederationEphemeralKeyPair {
    private_key: EphemeralPrivateKey,
    public_key_bytes: Vec<u8>,
}

impl FederationEphemeralKeyPair {
    pub fn generate() -> TaskFlowResult<Self> {
        let rng = SystemRandom::new();
        let private_key = EphemeralPrivateKey::generate(&X25519, &rng).map_err(|_| {
            TaskFlowError::Internal("failed generating X25519 ephemeral private key".into())
        })?;
        let public_key = private_key.compute_public_key().map_err(|_| {
            TaskFlowError::Internal("failed computing X25519 ephemeral public key".into())
        })?;
        Ok(Self {
            private_key,
            public_key_bytes: public_key.as_ref().to_vec(),
        })
    }

    pub fn public_key_b64(&self) -> String {
        general_purpose::URL_SAFE_NO_PAD.encode(&self.public_key_bytes)
    }

    pub fn derive_session_key(
        self,
        peer_pubkey_b64: &str,
        channel_session_id: &str,
        member_cluster_id: &str,
        hub_cluster_id: &str,
    ) -> TaskFlowResult<FederationSessionKey> {
        let peer_bytes = decode_b64_flexible(peer_pubkey_b64, "peer X25519 public key")?;
        if peer_bytes.len() != 32 {
            return Err(TaskFlowError::InvalidRequest(format!(
                "invalid peer X25519 public key length: expected 32, got {}",
                peer_bytes.len()
            )));
        }
        let peer_pk = UnparsedPublicKey::new(&X25519, &peer_bytes);
        let salt_str = format!("{channel_session_id}|{member_cluster_id}|{hub_cluster_id}");
        agreement::agree_ephemeral(self.private_key, &peer_pk, |shared_secret| {
            let salt = Salt::new(HKDF_SHA256, salt_str.as_bytes());
            let prk = salt.extract(shared_secret);

            let mut aead_key = [0u8; MASTER_KEY_LEN];
            prk.expand(&[b"taskflow-fed-v1-aead"], FedKeyLen32)
                .and_then(|okm| okm.fill(&mut aead_key))
                .map_err(|_| TaskFlowError::Internal("HKDF expand failed for aead key".into()))?;

            let mut auth_key = [0u8; MASTER_KEY_LEN];
            if prk
                .expand(&[b"taskflow-fed-v1-auth"], FedKeyLen32)
                .and_then(|okm| okm.fill(&mut auth_key))
                .is_err()
            {
                aead_key.zeroize();
                return Err(TaskFlowError::Internal(
                    "HKDF expand failed for auth key".into(),
                ));
            }
            Ok(FederationSessionKey { aead_key, auth_key })
        })
        .map_err(|_| TaskFlowError::InvalidRequest("X25519 key agreement failed".into()))?
    }
}

/// Forward-secret ephemeral session keys for one `HUB_INITIATED_ONDEMAND` federation channel.
/// Automatically zeroized on drop when the channel closes or expires.
pub struct FederationSessionKey {
    aead_key: [u8; MASTER_KEY_LEN],
    auth_key: [u8; MASTER_KEY_LEN],
}

impl Drop for FederationSessionKey {
    fn drop(&mut self) {
        self.aead_key.zeroize();
        self.auth_key.zeroize();
    }
}

impl FederationSessionKey {
    pub fn auth_token_b64(&self) -> Zeroizing<String> {
        Zeroizing::new(general_purpose::URL_SAFE_NO_PAD.encode(self.auth_key))
    }

    pub fn verify_auth_token_b64(&self, candidate: &str) -> bool {
        let Ok(decoded) = decode_b64_flexible(candidate, "channel auth token") else {
            return false;
        };
        let max_len = self.auth_key.len().max(decoded.len());
        let mut diff: u8 = (self.auth_key.len() != decoded.len()) as u8;
        for i in 0..max_len {
            let a = *self.auth_key.get(i).unwrap_or(&0);
            let b = *decoded.get(i).unwrap_or(&0);
            diff |= a ^ b;
        }
        diff == 0
    }

    pub fn seal_json<T: serde::Serialize>(
        &self,
        aad: &str,
        value: &T,
    ) -> TaskFlowResult<(String, String)> {
        let mut nonce_bytes = [0u8; NONCE_LEN];
        SystemRandom::new()
            .fill(&mut nonce_bytes)
            .map_err(|_| TaskFlowError::Internal("rng failure generating envelope nonce".into()))?;
        let unbound = UnboundKey::new(&CHACHA20_POLY1305, &self.aead_key)
            .map_err(|_| TaskFlowError::Internal("invalid federation AEAD key".into()))?;
        let key = LessSafeKey::new(unbound);
        let nonce = Nonce::assume_unique_for_key(nonce_bytes);
        let aad_val = Aad::from(aad.as_bytes());
        let mut plaintext = serde_json::to_vec(value)
            .map_err(|e| TaskFlowError::Internal(format!("serialize envelope payload: {e}")))?;
        if key
            .seal_in_place_append_tag(nonce, aad_val, &mut plaintext)
            .is_err()
        {
            plaintext.zeroize();
            return Err(TaskFlowError::Internal(
                "federation envelope seal failure".into(),
            ));
        }
        let nonce_b64 = general_purpose::URL_SAFE_NO_PAD.encode(nonce_bytes);
        let cipher_b64 = general_purpose::URL_SAFE_NO_PAD.encode(&plaintext);
        plaintext.zeroize();
        Ok((nonce_b64, cipher_b64))
    }

    pub fn open_json<T: serde::de::DeserializeOwned>(
        &self,
        aad: &str,
        nonce_b64: &str,
        ciphertext_b64: &str,
    ) -> TaskFlowResult<T> {
        let nonce_vec = decode_b64_flexible(nonce_b64, "envelope nonce")?;
        if nonce_vec.len() != NONCE_LEN {
            return Err(TaskFlowError::InvalidRequest(
                "federation envelope invalid nonce length".into(),
            ));
        }
        let mut nonce_arr = [0u8; NONCE_LEN];
        nonce_arr.copy_from_slice(&nonce_vec);
        let mut buf = Zeroizing::new(decode_b64_flexible(ciphertext_b64, "envelope ciphertext")?);
        let unbound = UnboundKey::new(&CHACHA20_POLY1305, &self.aead_key)
            .map_err(|_| TaskFlowError::Internal("invalid federation AEAD key".into()))?;
        let key = LessSafeKey::new(unbound);
        let nonce = Nonce::assume_unique_for_key(nonce_arr);
        let aad_val = Aad::from(aad.as_bytes());
        let opened = key.open_in_place(nonce, aad_val, &mut buf).map_err(|_| {
            TaskFlowError::Unauthorized(
                "federation envelope decryption failed (integrity or AAD mismatch)".into(),
            )
        })?;
        serde_json::from_slice::<T>(opened).map_err(|e| {
            TaskFlowError::InvalidRequest(format!("federation envelope payload decode failed: {e}"))
        })
    }
}

fn build_aad(credential_id: &str, kind: CredentialKind, revision: i64) -> String {
    format!("{credential_id}:{}:{revision}", kind.as_str())
}

fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn decode_hex(raw: &str) -> Result<Zeroizing<[u8; MASTER_KEY_LEN]>, String> {
    let b = raw.as_bytes();
    if b.len() != MASTER_KEY_LEN * 2 {
        return Err("expected 64 hex chars".into());
    }
    let mut out = Zeroizing::new([0u8; MASTER_KEY_LEN]);
    for (i, chunk) in b.chunks_exact(2).enumerate() {
        let hi = (chunk[0] as char)
            .to_digit(16)
            .ok_or_else(|| "invalid hex digit".to_string())?;
        let lo = (chunk[1] as char)
            .to_digit(16)
            .ok_or_else(|| "invalid hex digit".to_string())?;
        out[i] = ((hi << 4) | lo) as u8;
    }
    Ok(out)
}

fn decode_key_material(raw: &str) -> Result<Zeroizing<[u8; MASTER_KEY_LEN]>, String> {
    let trimmed = raw.trim();
    if trimmed.len() == MASTER_KEY_LEN * 2 && trimmed.chars().all(|c| c.is_ascii_hexdigit()) {
        return decode_hex(trimmed);
    }
    let decoded = Zeroizing::new(
        general_purpose::STANDARD
            .decode(trimmed)
            .or_else(|_| general_purpose::URL_SAFE.decode(trimmed))
            .or_else(|_| general_purpose::STANDARD_NO_PAD.decode(trimmed))
            .map_err(|_| "expected 64-char hex or 32-byte base64 key".to_string())?,
    );
    if decoded.len() != MASTER_KEY_LEN {
        return Err(format!(
            "decoded key must be {MASTER_KEY_LEN} bytes, got {}",
            decoded.len()
        ));
    }
    let mut out = Zeroizing::new([0u8; MASTER_KEY_LEN]);
    out.copy_from_slice(&decoded);
    Ok(out)
}

enum WriteExclusiveError {
    AlreadyExists,
    Other(TaskFlowError),
}

fn load_existing_key_file(key_path: &Path) -> TaskFlowResult<MasterKey> {
    check_existing_key_permissions(key_path);
    let raw = Zeroizing::new(std::fs::read_to_string(key_path).map_err(|e| {
        TaskFlowError::Internal(format!("failed reading master key {:?}: {e}", key_path))
    })?);
    let bytes = decode_key_material(raw.trim()).map_err(|msg| {
        TaskFlowError::Internal(format!("corrupt master.key {:?}: {msg}", key_path))
    })?;
    Ok(MasterKey::from_bytes(*bytes))
}

fn write_secret_key_file(path: &Path, data: &[u8]) -> TaskFlowResult<()> {
    use std::io::Write as _;
    let mut opts = std::fs::OpenOptions::new();
    opts.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600);
    }
    let mut f = opts.open(path).map_err(|e| {
        TaskFlowError::Internal(format!("failed creating key file {:?}: {e}", path))
    })?;
    if let Err(err) = restrict_key_file_permissions(path) {
        drop(f);
        let _ = std::fs::remove_file(path);
        return Err(err);
    }
    if let Err(e) = f.write_all(data).and_then(|_| f.sync_all()) {
        drop(f);
        let _ = std::fs::remove_file(path);
        return Err(TaskFlowError::Internal(format!(
            "failed writing key file {:?}: {e}",
            path
        )));
    }
    Ok(())
}

fn write_new_key_file_exclusive(path: &Path, data: &[u8]) -> Result<(), WriteExclusiveError> {
    use std::io::Write as _;
    let mut opts = std::fs::OpenOptions::new();
    opts.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600);
    }
    let mut f = match opts.open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            return Err(WriteExclusiveError::AlreadyExists);
        }
        Err(e) => {
            return Err(WriteExclusiveError::Other(TaskFlowError::Internal(
                format!("failed creating key file {:?}: {e}", path),
            )));
        }
    };
    if let Err(err) = restrict_key_file_permissions(path) {
        drop(f);
        let _ = std::fs::remove_file(path);
        return Err(WriteExclusiveError::Other(err));
    }
    if let Err(e) = f.write_all(data).and_then(|_| f.sync_all()) {
        drop(f);
        let _ = std::fs::remove_file(path);
        return Err(WriteExclusiveError::Other(TaskFlowError::Internal(
            format!("failed writing key file {:?}: {e}", path),
        )));
    }
    Ok(())
}

#[cfg(unix)]
fn check_existing_key_permissions(path: &Path) {
    use std::os::unix::fs::PermissionsExt as _;
    if let Ok(meta) = std::fs::metadata(path) {
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            tracing::warn!(
                path = %path.display(),
                mode = format!("{mode:o}"),
                "master.key has permissive permissions; tightening to 0600"
            );
            let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
        }
    }
}

#[cfg(not(unix))]
fn check_existing_key_permissions(_path: &Path) {}

#[cfg(unix)]
fn restrict_key_file_permissions(path: &Path) -> TaskFlowResult<()> {
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).map_err(|e| {
        TaskFlowError::Internal(format!(
            "failed setting 0600 permissions on {:?}: {e}",
            path
        ))
    })
}

#[cfg(windows)]
fn resolve_windows_principal_grant() -> TaskFlowResult<String> {
    if let Ok(out) = std::process::Command::new("whoami")
        .args(["/user", "/fo", "csv", "/nh"])
        .output()
        && out.status.success()
    {
        let stdout = String::from_utf8_lossy(&out.stdout);
        // CSV line: "DOMAIN\\user","S-1-5-..."
        if let Some(sid_raw) = stdout.trim().rsplit(',').next() {
            let sid = sid_raw.trim().trim_matches('"').trim();
            if sid.starts_with("S-1-") {
                return Ok(format!("*{sid}:F"));
            }
        }
    }
    let user = std::env::var("USERNAME")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            TaskFlowError::Internal(
                "cannot resolve current Windows account SID or USERNAME when hardening master.key ACL"
                    .into(),
            )
        })?;
    let principal = std::env::var("USERDOMAIN")
        .ok()
        .map(|d| d.trim().to_string())
        .filter(|d| !d.is_empty())
        .map(|d| format!("{d}\\{user}"))
        .unwrap_or(user);
    Ok(format!("{principal}:F"))
}

#[cfg(windows)]
fn restrict_key_file_permissions(path: &Path) -> TaskFlowResult<()> {
    let grant = resolve_windows_principal_grant()?;
    let out = std::process::Command::new("icacls")
        .arg(path)
        .args(["/inheritance:r", "/grant:r", &grant])
        .output()
        .map_err(|e| TaskFlowError::Internal(format!("icacls failed on {:?}: {e}", path)))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        return Err(TaskFlowError::Internal(format!(
            "icacls failed on {:?} with {}: {}",
            path, out.status, stderr
        )));
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn restrict_key_file_permissions(_path: &Path) -> TaskFlowResult<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aead_encrypt_decrypt_roundtrip_and_aad_tamper_fails() {
        let mk = MasterKey::from_bytes([0x42; MASTER_KEY_LEN]);
        let payload = CredentialSecretPayload::ApiToken {
            token: "tok-super-secret-value-1234".into(),
            scheme: "Bearer".into(),
            header_name: "Authorization".into(),
            endpoint_hint: Some("https://api.example.com".into()),
        };
        let (nonce, cipher) = mk
            .encrypt_secret("CRED-1", CredentialKind::ApiToken, 1, &payload)
            .unwrap();
        assert!(!String::from_utf8_lossy(&cipher).contains("tok-super-secret"));

        let dec = mk
            .decrypt_secret("CRED-1", CredentialKind::ApiToken, 1, &nonce, &cipher)
            .unwrap();
        assert_eq!(dec, payload);

        // Wrong credential_id AAD
        assert!(
            mk.decrypt_secret("CRED-2", CredentialKind::ApiToken, 1, &nonce, &cipher)
                .is_err()
        );
        // Wrong revision AAD
        assert!(
            mk.decrypt_secret("CRED-1", CredentialKind::ApiToken, 2, &nonce, &cipher)
                .is_err()
        );
        // Tampered ciphertext
        let mut tampered = cipher.clone();
        tampered[0] ^= 0xff;
        assert!(
            mk.decrypt_secret("CRED-1", CredentialKind::ApiToken, 1, &nonce, &tampered)
                .is_err()
        );
    }

    #[test]
    fn orchestrator_token_prefix_and_legacy_verification() {
        let mk = MasterKey::from_bytes([0x42; MASTER_KEY_LEN]);
        let tok = mk.derive_orchestrator_token("WS-1");
        assert!(tok.starts_with(ORCHESTRATOR_TOKEN_PREFIX));
        assert!(mk.verify_orchestrator_token("WS-1", &tok));

        // Legacy unprefixed tokens must remain accepted for backward compatibility.
        let legacy = tok.strip_prefix(ORCHESTRATOR_TOKEN_PREFIX).unwrap();
        assert!(mk.verify_orchestrator_token("WS-1", legacy));

        // Wrong workspace ID, tampered token, and empty token must fail.
        assert!(!mk.verify_orchestrator_token("WS-2", &tok));
        assert!(!mk.verify_orchestrator_token("WS-2", legacy));
        let mut tampered_chars: Vec<char> = tok.chars().collect();
        let last = tampered_chars.last_mut().unwrap();
        *last = if *last == 'A' { 'B' } else { 'A' };
        let tampered: String = tampered_chars.into_iter().collect();
        assert!(!mk.verify_orchestrator_token("WS-1", &tampered));
        assert!(!mk.verify_orchestrator_token("WS-1", ""));
    }

    #[test]
    fn master_key_raw_secret_roundtrip_and_aad_check() {
        let mk = MasterKey::from_bytes([0x5a; MASTER_KEY_LEN]);
        let secret = b"tfed_super_secret_peer_token_abc123";
        let (nonce, cipher) = mk.encrypt_raw_secret("fed-member:M1", secret).unwrap();
        assert_ne!(cipher.as_slice(), secret);
        let dec = mk
            .decrypt_raw_secret("fed-member:M1", &nonce, &cipher)
            .unwrap();
        assert_eq!(dec.as_slice(), secret);
        assert!(
            mk.decrypt_raw_secret("fed-member:M2", &nonce, &cipher)
                .is_err()
        );
    }

    #[test]
    fn federation_x25519_hkdf_chacha20_envelope_roundtrip_and_tamper_guard() {
        let hub_kp = FederationEphemeralKeyPair::generate().unwrap();
        let mem_kp = FederationEphemeralKeyPair::generate().unwrap();
        let hub_pub = hub_kp.public_key_b64();
        let mem_pub = mem_kp.public_key_b64();

        let hub_sk = hub_kp
            .derive_session_key(&mem_pub, "FCH-1", "CLS-MEM", "CLS-HUB")
            .unwrap();
        let mem_sk = mem_kp
            .derive_session_key(&hub_pub, "FCH-1", "CLS-MEM", "CLS-HUB")
            .unwrap();

        let auth = hub_sk.auth_token_b64();
        assert!(mem_sk.verify_auth_token_b64(&auth));
        assert!(!mem_sk.verify_auth_token_b64("wrong-auth-token"));

        let payload = CredentialSecretPayload::ApiToken {
            token: "sk-fed-ephemeral-secret-9999".into(),
            scheme: "Bearer".into(),
            header_name: "Authorization".into(),
            endpoint_hint: Some("https://llm.internal".into()),
        };
        let aad = "FCH-1|TRF-1|CLS-HUB|CLS-MEM|CRED-1|2";
        let (nonce, cipher) = hub_sk.seal_json(aad, &payload).unwrap();
        assert!(!cipher.contains("sk-fed-ephemeral-secret"));

        let opened: CredentialSecretPayload = mem_sk.open_json(aad, &nonce, &cipher).unwrap();
        assert_eq!(opened, payload);

        // Wrong AAD must fail
        assert!(
            mem_sk
                .open_json::<CredentialSecretPayload>(
                    "FCH-1|TRF-2|CLS-HUB|CLS-MEM|CRED-1|2",
                    &nonce,
                    &cipher
                )
                .is_err()
        );
        // Different channel_session_id produces unrelated session key
        let h2 = FederationEphemeralKeyPair::generate().unwrap();
        let m2 = FederationEphemeralKeyPair::generate().unwrap();
        let m2_pub = m2.public_key_b64();
        let wrong_sk = h2
            .derive_session_key(&m2_pub, "FCH-OTHER", "CLS-MEM", "CLS-HUB")
            .unwrap();
        assert!(
            wrong_sk
                .open_json::<CredentialSecretPayload>(aad, &nonce, &cipher)
                .is_err()
        );
    }
}
