//! At-rest encryption for snapshots (`REL-09`, `#2458`).
//!
//! A `.sgsnap` is a gzipped stream of JSON lines (or a v3 Parquet tar). This
//! wraps that stream rather than changing it, so what is encrypted is exactly
//! what would otherwise have been written, and an unencrypted snapshot still
//! loads unchanged.
//!
//! # Containers (`v1` and `v2`)
//!
//! **`v1` (`SGSNAPENC\0\0\x01`)** — raw 32-byte symmetric key, ChaCha20-Poly1305:
//! ```text
//! magic         12 bytes   "SGSNAPENC\0\0\x01"
//! prefix         8 bytes   random, per file
//! frames         repeated  [u32 LE length][ciphertext + tag] ... terminator frame
//! ```
//!
//! **`v2` (`SGSNAPENC\0\0\x02`, `#2458`)** — crypto-agility header with
//! selectable AEAD (`ChaCha20-Poly1305` or `AES-256-GCM`) and optional hybrid
//! post-quantum `X25519 + ML-KEM-768` (FIPS 203) per-snapshot DEK wrapping
//! delegated strictly to `aws-lc-rs`:
//! ```text
//! magic         12 bytes   "SGSNAPENC\0\0\x02"
//! aead_alg_id    1 byte    0x01 = ChaCha20-Poly1305 (default), 0x02 = AES-256-GCM
//! kek_alg_id     1 byte    0x00 = raw 32-byte symmetric key, 0x01 = hybrid X25519 + ML-KEM-768
//! kek_len        2 bytes   u16 LE length of wrapped DEK (0 when kek_alg_id == 0x00)
//! wrapped_dek    N bytes   [32 B eph X25519 pub][1088 B ML-KEM-768 ct][12 B nonce][48 B AES-256-GCM DEK+tag]
//! prefix         8 bytes   random per-file nonce prefix
//! frames         repeated  [u32 LE length][ciphertext + tag] ... explicit terminator frame
//! ```
//!
//! Both `v1` and plaintext `.sgsnap` remain readable forever.

use std::io::{Read, Write};
use std::path::Path;
use std::str::FromStr;

#[cfg(not(any(miri, target_family = "wasm")))]
use aws_lc_rs::aead::{
    Aad, LessSafeKey, Nonce as LcNonce, UnboundKey, AES_256_GCM, CHACHA20_POLY1305,
};
#[cfg(not(any(miri, target_family = "wasm")))]
use aws_lc_rs::agreement::{self, PrivateKey, UnparsedPublicKey, X25519};
#[cfg(not(any(miri, target_family = "wasm")))]
use aws_lc_rs::hkdf::{Salt, HKDF_SHA256};
#[cfg(not(any(miri, target_family = "wasm")))]
use aws_lc_rs::kem::{Ciphertext, DecapsulationKey, EncapsulationKey, ML_KEM_768};
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};
#[cfg(not(any(miri, target_family = "wasm")))]
use sha2::{Digest, Sha256};

/// Shared 11-byte prefix before the 1-byte container version.
const MAGIC_PREFIX: &[u8; 11] = b"SGSNAPENC\0\0";
/// `v1` magic (`ChaCha20-Poly1305` with raw 32-byte symmetric key).
pub const MAGIC_V1: &[u8; 12] = b"SGSNAPENC\0\0\x01";
/// `v2` magic (`#2458` crypto-agility header + optional hybrid `X25519 + ML-KEM-768` KEK).
pub const MAGIC_V2: &[u8; 12] = b"SGSNAPENC\0\0\x02";

/// Plaintext bytes per frame. 64 KiB keeps the per-frame tag overhead under
/// 0.03% while bounding how much has to be held at once.
const FRAME: usize = 64 * 1024;
/// Maximum encrypted frame payload (`FRAME` + 16-byte AEAD tag).
const MAX_SEALED_FRAME: usize = FRAME + 16;

/// The marker that says a stream ended where it meant to.
const TERMINATOR: &[u8] = b"end";

/// Bytes of key material a symmetric snapshot key file must hold.
pub const KEY_BYTES: usize = 32;

/// X25519 raw public/private key size in bytes.
pub const X25519_KEY_BYTES: usize = 32;
/// ML-KEM-768 (FIPS 203) public encapsulation key size in bytes.
pub const MLKEM768_PUB_BYTES: usize = 1184;
/// ML-KEM-768 (FIPS 203) secret decapsulation key size in bytes.
pub const MLKEM768_PRIV_BYTES: usize = 2400;
/// ML-KEM-768 ciphertext size in bytes.
pub const MLKEM768_CT_BYTES: usize = 1088;

/// Hybrid `X25519 + ML-KEM-768` public key size (`32 + 1184 = 1216` bytes).
pub const HYBRID_PUBLIC_KEY_BYTES: usize = X25519_KEY_BYTES + MLKEM768_PUB_BYTES;
/// Hybrid `X25519 + ML-KEM-768` private key size (`32 + 2400 = 2432` bytes).
pub const HYBRID_PRIVATE_KEY_BYTES: usize = X25519_KEY_BYTES + MLKEM768_PRIV_BYTES;
/// Wrapped DEK envelope size (`32 + 1088 + 12 + 48 = 1180` bytes).
pub const HYBRID_WRAPPED_DEK_BYTES: usize = X25519_KEY_BYTES + MLKEM768_CT_BYTES + 12 + 48;

/// `v2` AEAD algorithm selector (`aead_alg_id`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum AeadAlgorithm {
    /// `0x01` — ChaCha20-Poly1305 (256-bit key, 96-bit nonce, 128-bit tag).
    #[default]
    ChaCha20Poly1305 = 0x01,
    /// `0x02` — AES-256-GCM (256-bit key, 96-bit nonce, 128-bit tag, CNSA 2.0 / FIPS).
    Aes256Gcm = 0x02,
}

impl AeadAlgorithm {
    pub fn id(self) -> u8 {
        self as u8
    }

    pub fn from_id(id: u8) -> Result<Self, String> {
        match id {
            0x01 => Ok(AeadAlgorithm::ChaCha20Poly1305),
            0x02 => Ok(AeadAlgorithm::Aes256Gcm),
            other => Err(format!(
                "unsupported SGSNAPENC v2 AEAD algorithm id 0x{other:02x} (expected 0x01 ChaCha20-Poly1305 or 0x02 AES-256-GCM)"
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            AeadAlgorithm::ChaCha20Poly1305 => "chacha20-poly1305",
            AeadAlgorithm::Aes256Gcm => "aes-256-gcm",
        }
    }
}

impl FromStr for AeadAlgorithm {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "chacha20-poly1305" | "chacha20" | "chacha" => Ok(AeadAlgorithm::ChaCha20Poly1305),
            "aes-256-gcm" | "aes256gcm" | "aes" => Ok(AeadAlgorithm::Aes256Gcm),
            _ => Err(format!(
                "unknown AEAD algorithm {s:?}; expected chacha20-poly1305 or aes-256-gcm"
            )),
        }
    }
}

/// `v2` KEK algorithm selector (`kek_alg_id`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum KekAlgorithm {
    /// `0x00` — raw 32-byte symmetric key (`kek_len == 0`).
    RawSymmetric = 0x00,
    /// `0x01` — hybrid `X25519 + ML-KEM-768` (FIPS 203) encapsulating a random 256-bit DEK.
    HybridX25519MlKem768 = 0x01,
}

impl KekAlgorithm {
    pub fn id(self) -> u8 {
        self as u8
    }

    pub fn from_id(id: u8) -> Result<Self, String> {
        match id {
            0x00 => Ok(KekAlgorithm::RawSymmetric),
            0x01 => Ok(KekAlgorithm::HybridX25519MlKem768),
            other => Err(format!(
                "unsupported SGSNAPENC v2 KEK algorithm id 0x{other:02x} (expected 0x00 raw symmetric or 0x01 X25519+ML-KEM-768)"
            )),
        }
    }
}

/// Hybrid `X25519 + ML-KEM-768` recipient public key (`1,216` bytes).
///
/// Safe to distribute to CI / backup producers: allows sealing `.sgsnap`
/// archives without holding decryption authority (`#2458`).
#[derive(Clone, PartialEq, Eq)]
pub struct HybridPublicKey {
    pub x25519_pub: [u8; X25519_KEY_BYTES],
    pub mlkem_pub: Vec<u8>,
}

impl std::fmt::Debug for HybridPublicKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "HybridPublicKey(x25519+mlkem768, {} bytes)",
            HYBRID_PUBLIC_KEY_BYTES
        )
    }
}

impl HybridPublicKey {
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() != HYBRID_PUBLIC_KEY_BYTES {
            return Err(format!(
                "hybrid public key holds {} bytes; expected {HYBRID_PUBLIC_KEY_BYTES} (32 B X25519 + {MLKEM768_PUB_BYTES} B ML-KEM-768)",
                bytes.len()
            ));
        }
        // Validate ML-KEM-768 public key structure immediately via aws-lc-rs.
        #[cfg(not(any(miri, target_family = "wasm")))]
        let _ = EncapsulationKey::new(&ML_KEM_768, &bytes[X25519_KEY_BYTES..])
            .map_err(|_| "invalid ML-KEM-768 public key".to_string())?;
        let mut x25519_pub = [0u8; X25519_KEY_BYTES];
        x25519_pub.copy_from_slice(&bytes[..X25519_KEY_BYTES]);
        Ok(Self {
            x25519_pub,
            mlkem_pub: bytes[X25519_KEY_BYTES..].to_vec(),
        })
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(HYBRID_PUBLIC_KEY_BYTES);
        out.extend_from_slice(&self.x25519_pub);
        out.extend_from_slice(&self.mlkem_pub);
        out
    }

    pub fn to_hex_file(&self) -> String {
        let hex: String = self.to_bytes().iter().map(|b| format!("{b:02x}")).collect();
        format!("# samyama-hybrid-pubkey-v1 x25519+mlkem768\n{hex}\n")
    }
}

/// Hybrid `X25519 + ML-KEM-768` recipient private key (`2,432` bytes).
#[derive(Clone)]
pub struct HybridPrivateKey {
    x25519_seed: [u8; X25519_KEY_BYTES],
    mlkem_priv: Vec<u8>,
}

impl std::fmt::Debug for HybridPrivateKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HybridPrivateKey(x25519+mlkem768, [REDACTED])")
    }
}

impl HybridPrivateKey {
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() != HYBRID_PRIVATE_KEY_BYTES {
            return Err(format!(
                "hybrid private key holds {} bytes; expected {HYBRID_PRIVATE_KEY_BYTES} (32 B X25519 + {MLKEM768_PRIV_BYTES} B ML-KEM-768)",
                bytes.len()
            ));
        }
        #[cfg(not(any(miri, target_family = "wasm")))]
        {
            let _ = PrivateKey::from_private_key(&X25519, &bytes[..X25519_KEY_BYTES])
                .map_err(|_| "invalid X25519 private key".to_string())?;
            let _ = DecapsulationKey::new(&ML_KEM_768, &bytes[X25519_KEY_BYTES..])
                .map_err(|_| "invalid ML-KEM-768 decapsulation key".to_string())?;
        }
        let mut x25519_seed = [0u8; X25519_KEY_BYTES];
        x25519_seed.copy_from_slice(&bytes[..X25519_KEY_BYTES]);
        Ok(Self {
            x25519_seed,
            mlkem_priv: bytes[X25519_KEY_BYTES..].to_vec(),
        })
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(HYBRID_PRIVATE_KEY_BYTES);
        out.extend_from_slice(&self.x25519_seed);
        out.extend_from_slice(&self.mlkem_priv);
        out
    }

    pub fn to_hex_file(&self) -> String {
        let hex: String = self.to_bytes().iter().map(|b| format!("{b:02x}")).collect();
        format!("# samyama-hybrid-privkey-v1 x25519+mlkem768\n{hex}\n")
    }
}

/// Generate a fresh hybrid `X25519 + ML-KEM-768` keypair via `aws-lc-rs`.
#[cfg(not(any(miri, target_family = "wasm")))]
pub fn generate_hybrid_keypair() -> Result<(HybridPublicKey, HybridPrivateKey), String> {
    let mut x25519_seed = [0u8; X25519_KEY_BYTES];
    os_random(&mut x25519_seed)?;
    let x_priv = PrivateKey::from_private_key(&X25519, &x25519_seed)
        .map_err(|_| "failed to construct X25519 private key".to_string())?;
    let x_pub = x_priv
        .compute_public_key()
        .map_err(|_| "failed to compute X25519 public key".to_string())?;
    let mut x25519_pub = [0u8; X25519_KEY_BYTES];
    x25519_pub.copy_from_slice(x_pub.as_ref());

    let decap = DecapsulationKey::generate(&ML_KEM_768)
        .map_err(|_| "failed to generate ML-KEM-768 keypair".to_string())?;
    let encap = decap
        .encapsulation_key()
        .map_err(|_| "failed to derive ML-KEM-768 encapsulation key".to_string())?;
    let mlkem_pub = encap
        .key_bytes()
        .map_err(|_| "failed to export ML-KEM-768 public key bytes".to_string())?
        .as_ref()
        .to_vec();
    let mlkem_priv = decap
        .key_bytes()
        .map_err(|_| "failed to export ML-KEM-768 private key bytes".to_string())?
        .as_ref()
        .to_vec();

    Ok((
        HybridPublicKey {
            x25519_pub,
            mlkem_pub,
        },
        HybridPrivateKey {
            x25519_seed,
            mlkem_priv,
        },
    ))
}

#[cfg(any(miri, target_family = "wasm"))]
pub fn generate_hybrid_keypair() -> Result<(HybridPublicKey, HybridPrivateKey), String> {
    Err("this needs the aws-lc-rs C library, which a browser build and Miri do not have".to_string())
}

/// Key material capable of decrypting an encrypted `.sgsnap` (`v1` or `v2`).
#[derive(Clone)]
pub enum SnapshotDecryptionKey {
    /// Raw 32-byte symmetric key (`v1`, or `v2` with `kek_alg_id == 0x00`).
    Symmetric([u8; KEY_BYTES]),
    /// Hybrid `X25519 + ML-KEM-768` private key (`v2` with `kek_alg_id == 0x01`).
    HybridPrivate(HybridPrivateKey),
}

impl std::fmt::Debug for SnapshotDecryptionKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Symmetric(_) => write!(f, "Symmetric([REDACTED])"),
            Self::HybridPrivate(k) => f.debug_tuple("HybridPrivate").field(k).finish(),
        }
    }
}

/// Encryption target for writing an `SGSNAPENC\0\0\x02` stream (`#2458`).
#[derive(Clone)]
pub enum SnapshotEncryptionRecipient {
    /// `kek_alg_id = 0x00` — direct 32-byte symmetric key.
    Symmetric([u8; KEY_BYTES]),
    /// `kek_alg_id = 0x01` — hybrid `X25519 + ML-KEM-768` public key wrapping a
    /// fresh random per-snapshot 256-bit DEK.
    HybridPublic(HybridPublicKey),
}

impl std::fmt::Debug for SnapshotEncryptionRecipient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Symmetric(_) => write!(f, "Symmetric([REDACTED])"),
            Self::HybridPublic(k) => f.debug_tuple("HybridPublic").field(k).finish(),
        }
    }
}

/// Is this the start of an encrypted snapshot (`v1`, `v2`, or any `SGSNAPENC` version)?
///
/// Reads only the first 12 bytes, so an unencrypted snapshot is not disturbed.
pub fn looks_encrypted(head: &[u8]) -> bool {
    head.len() >= MAGIC_V1.len() && &head[..MAGIC_PREFIX.len()] == MAGIC_PREFIX.as_slice()
}

/// Strip `# ...` comment lines and whitespace, decoding hex bytes when `raw` is text.
fn decode_raw_or_hex(raw: &[u8], expected_bytes: &[usize], path: &Path) -> Result<Vec<u8>, String> {
    if expected_bytes.contains(&raw.len()) {
        return Ok(raw.to_vec());
    }
    let text = String::from_utf8_lossy(raw);
    let mut hex = String::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        for c in trimmed.chars() {
            if !c.is_whitespace() {
                hex.push(c);
            }
        }
    }
    // Sliced by byte below, so anything but ASCII is refused here.
    if !hex.is_ascii() || !hex.len().is_multiple_of(2) || !expected_bytes.iter().any(|&b| b * 2 == hex.len()) {
        let wanted: Vec<String> = expected_bytes.iter().map(|b| format!("{b}")).collect();
        return Err(format!(
            "{} holds {} bytes; expected {} raw bytes (or twice that in hexadecimal)",
            path.display(),
            raw.len(),
            wanted.join(" or ")
        ));
    }
    let mut out = vec![0u8; hex.len() / 2];
    for (i, b) in out.iter_mut().enumerate() {
        *b = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16)
            .map_err(|_| format!("{} is not hexadecimal", path.display()))?;
    }
    Ok(out)
}

/// Read a 32-byte symmetric key from a file holding either raw bytes or hex.
pub fn read_key(path: &Path) -> Result<[u8; KEY_BYTES], String> {
    let raw = std::fs::read(path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    let decoded = decode_raw_or_hex(&raw, &[KEY_BYTES], path)?;
    let mut k = [0u8; KEY_BYTES];
    k.copy_from_slice(&decoded);
    Ok(k)
}

/// Read a hybrid `X25519 + ML-KEM-768` public key (`1,216` bytes raw or hex).
pub fn read_hybrid_public_key(path: &Path) -> Result<HybridPublicKey, String> {
    let raw = std::fs::read(path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    let decoded = decode_raw_or_hex(&raw, &[HYBRID_PUBLIC_KEY_BYTES], path)?;
    HybridPublicKey::from_bytes(&decoded)
}

/// Read either a 32-byte symmetric key or a 2,432-byte hybrid `X25519 + ML-KEM-768`
/// private key for decryption (`snapshot-decrypt --decrypt-key`).
pub fn read_decryption_key(path: &Path) -> Result<SnapshotDecryptionKey, String> {
    let raw = std::fs::read(path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    let decoded = decode_raw_or_hex(&raw, &[KEY_BYTES, HYBRID_PRIVATE_KEY_BYTES], path)?;
    if decoded.len() == KEY_BYTES {
        let mut k = [0u8; KEY_BYTES];
        k.copy_from_slice(&decoded);
        Ok(SnapshotDecryptionKey::Symmetric(k))
    } else {
        Ok(SnapshotDecryptionKey::HybridPrivate(
            HybridPrivateKey::from_bytes(&decoded)?,
        ))
    }
}

/// Fill `buf` from the operating system's random source.
pub fn os_random(buf: &mut [u8]) -> Result<(), String> {
    use rand::RngCore;
    rand::rngs::OsRng
        .try_fill_bytes(buf)
        .map_err(|e| format!("cannot read the OS random source: {e}"))
}

/// A fresh 32-byte symmetric key from the OS random source, as hex.
pub fn generate_key() -> Result<String, String> {
    let mut raw = [0u8; KEY_BYTES];
    os_random(&mut raw)?;
    Ok(raw.iter().map(|b| format!("{b:02x}")).collect())
}

#[cfg(not(any(miri, target_family = "wasm")))]
fn derive_hybrid_kek(
    ss_x25519: &[u8],
    ss_mlkem: &[u8],
    eph_pub: &[u8; X25519_KEY_BYTES],
    recip_x25519_pub: &[u8; X25519_KEY_BYTES],
    kem_ct: &[u8],
    aead_alg: AeadAlgorithm,
) -> Result<LessSafeKey, String> {
    let mut ikm = Vec::with_capacity(ss_x25519.len() + ss_mlkem.len());
    ikm.extend_from_slice(ss_x25519);
    ikm.extend_from_slice(ss_mlkem);

    let mut transcript = Sha256::new();
    transcript.update(eph_pub);
    transcript.update(recip_x25519_pub);
    transcript.update(kem_ct);
    let th = transcript.finalize();

    let salt = Salt::new(HKDF_SHA256, b"samyama-sgsnapenc-v2-hybrid-x25519-mlkem768");
    let prk = salt.extract(&ikm);
    let alg_byte = [aead_alg.id()];
    let info: [&[u8]; 3] = [b"dek-wrap-aes256gcm", th.as_slice(), &alg_byte];
    let okm = prk
        .expand(&info, &AES_256_GCM)
        .map_err(|_| "HKDF expansion failed for hybrid KEK".to_string())?;
    Ok(LessSafeKey::new(UnboundKey::from(okm)))
}

#[cfg(not(any(miri, target_family = "wasm")))]
fn wrap_dek_hybrid(
    recipient: &HybridPublicKey,
    dek: &[u8; KEY_BYTES],
    aead_alg: AeadAlgorithm,
) -> Result<Vec<u8>, String> {
    // 1. Ephemeral X25519 ECDH
    let mut eph_seed = [0u8; X25519_KEY_BYTES];
    os_random(&mut eph_seed)?;
    let eph_priv = PrivateKey::from_private_key(&X25519, &eph_seed)
        .map_err(|_| "failed to construct ephemeral X25519 key".to_string())?;
    let eph_pub_obj = eph_priv
        .compute_public_key()
        .map_err(|_| "failed to compute ephemeral X25519 public key".to_string())?;
    let mut eph_pub = [0u8; X25519_KEY_BYTES];
    eph_pub.copy_from_slice(eph_pub_obj.as_ref());

    let peer_x = UnparsedPublicKey::new(&X25519, &recipient.x25519_pub);
    let ss_x25519 = agreement::agree(
        &eph_priv,
        peer_x,
        "X25519 key agreement with recipient public key failed".to_string(),
        |secret| Ok(secret.to_vec()),
    )?;

    // 2. ML-KEM-768 encapsulation (FIPS 203)
    let encap = EncapsulationKey::new(&ML_KEM_768, &recipient.mlkem_pub)
        .map_err(|_| "invalid recipient ML-KEM-768 public key".to_string())?;
    let (kem_ct_buf, ss_mlkem_buf) = encap
        .encapsulate()
        .map_err(|_| "ML-KEM-768 encapsulation failed".to_string())?;
    let kem_ct = kem_ct_buf.as_ref();
    if kem_ct.len() != MLKEM768_CT_BYTES {
        return Err(format!(
            "unexpected ML-KEM-768 ciphertext size {}",
            kem_ct.len()
        ));
    }

    // 3. Hybrid HKDF-SHA256 KEK derivation + AES-256-GCM DEK wrap
    let kek = derive_hybrid_kek(
        &ss_x25519,
        ss_mlkem_buf.as_ref(),
        &eph_pub,
        &recipient.x25519_pub,
        kem_ct,
        aead_alg,
    )?;
    let mut wrap_nonce = [0u8; 12];
    os_random(&mut wrap_nonce)?;
    let wrap_aad = [0x02u8, aead_alg.id(), KekAlgorithm::HybridX25519MlKem768.id()];
    let mut wrapped = dek.to_vec();
    kek.seal_in_place_append_tag(
        LcNonce::assume_unique_for_key(wrap_nonce),
        Aad::from(&wrap_aad),
        &mut wrapped,
    )
    .map_err(|_| "failed to wrap per-snapshot DEK".to_string())?;

    let mut out = Vec::with_capacity(HYBRID_WRAPPED_DEK_BYTES);
    out.extend_from_slice(&eph_pub);
    out.extend_from_slice(kem_ct);
    out.extend_from_slice(&wrap_nonce);
    out.extend_from_slice(&wrapped);
    debug_assert_eq!(out.len(), HYBRID_WRAPPED_DEK_BYTES);
    Ok(out)
}

#[cfg(any(miri, target_family = "wasm"))]
fn wrap_dek_hybrid(
    _recipient: &HybridPublicKey,
    _dek: &[u8; KEY_BYTES],
    _aead_alg: AeadAlgorithm,
) -> Result<Vec<u8>, String> {
    Err("this needs the aws-lc-rs C library, which a browser build and Miri do not have".to_string())
}

#[cfg(not(any(miri, target_family = "wasm")))]
fn unwrap_dek_hybrid(
    priv_key: &HybridPrivateKey,
    envelope: &[u8],
    aead_alg: AeadAlgorithm,
) -> Result<[u8; KEY_BYTES], String> {
    if envelope.len() != HYBRID_WRAPPED_DEK_BYTES {
        return Err(format!(
            "hybrid X25519+ML-KEM-768 wrapped_dek is {} bytes; expected {HYBRID_WRAPPED_DEK_BYTES}",
            envelope.len()
        ));
    }
    let mut eph_pub = [0u8; X25519_KEY_BYTES];
    eph_pub.copy_from_slice(&envelope[..X25519_KEY_BYTES]);
    let kem_ct = &envelope[X25519_KEY_BYTES..X25519_KEY_BYTES + MLKEM768_CT_BYTES];
    let nonce_start = X25519_KEY_BYTES + MLKEM768_CT_BYTES;
    let mut wrap_nonce = [0u8; 12];
    wrap_nonce.copy_from_slice(&envelope[nonce_start..nonce_start + 12]);
    let mut wrapped = envelope[nonce_start + 12..].to_vec();

    // 1. Static X25519 ECDH
    let x_priv = PrivateKey::from_private_key(&X25519, &priv_key.x25519_seed)
        .map_err(|_| "invalid X25519 private key".to_string())?;
    let x_pub_obj = x_priv
        .compute_public_key()
        .map_err(|_| "failed to compute recipient X25519 public key".to_string())?;
    let mut recip_x_pub = [0u8; X25519_KEY_BYTES];
    recip_x_pub.copy_from_slice(x_pub_obj.as_ref());

    let ss_x25519 = agreement::agree(
        &x_priv,
        UnparsedPublicKey::new(&X25519, &eph_pub),
        "X25519 key agreement failed while unwrapping snapshot DEK".to_string(),
        |secret| Ok(secret.to_vec()),
    )?;

    // 2. ML-KEM-768 decapsulation
    let decap = DecapsulationKey::new(&ML_KEM_768, &priv_key.mlkem_priv)
        .map_err(|_| "invalid ML-KEM-768 decapsulation key".to_string())?;
    let ss_mlkem = decap
        .decapsulate(Ciphertext::from(kem_ct))
        .map_err(|_| "ML-KEM-768 decapsulation failed".to_string())?;

    // 3. Hybrid HKDF-SHA256 KEK derivation + AES-256-GCM DEK unwrap
    let kek = derive_hybrid_kek(
        &ss_x25519,
        ss_mlkem.as_ref(),
        &eph_pub,
        &recip_x_pub,
        kem_ct,
        aead_alg,
    )?;
    let wrap_aad = [0x02u8, aead_alg.id(), KekAlgorithm::HybridX25519MlKem768.id()];
    let plain = kek
        .open_in_place(
            LcNonce::assume_unique_for_key(wrap_nonce),
            Aad::from(&wrap_aad),
            &mut wrapped,
        )
        .map_err(|_| {
            "snapshot DEK unwrap failed authentication: wrong hybrid private key, or the header was altered"
                .to_string()
        })?;
    if plain.len() != KEY_BYTES {
        return Err("unwrapped snapshot DEK has invalid length".to_string());
    }
    let mut dek = [0u8; KEY_BYTES];
    dek.copy_from_slice(plain);
    Ok(dek)
}

#[cfg(any(miri, target_family = "wasm"))]
fn unwrap_dek_hybrid(
    _priv_key: &HybridPrivateKey,
    _envelope: &[u8],
    _aead_alg: AeadAlgorithm,
) -> Result<[u8; KEY_BYTES], String> {
    Err("this needs the aws-lc-rs C library, which a browser build and Miri do not have".to_string())
}

enum FrameCipher {
    /// `v1` ChaCha20-Poly1305 (4-byte counter AAD).
    V1ChaCha(ChaCha20Poly1305),
    /// `v2` AEAD via `aws-lc-rs` (7-byte AAD binding `[counter_le_4, 0x02, aead_id, kek_id]`).
    #[cfg(not(any(miri, target_family = "wasm")))]
    V2 {
        key: LessSafeKey,
        header_meta: [u8; 3],
    },
}

impl FrameCipher {
    #[cfg(not(any(miri, target_family = "wasm")))]
    fn new_v2(dek: &[u8; KEY_BYTES], aead_alg: AeadAlgorithm, kek_alg: KekAlgorithm) -> Result<Self, String> {
        let alg = match aead_alg {
            AeadAlgorithm::ChaCha20Poly1305 => &CHACHA20_POLY1305,
            AeadAlgorithm::Aes256Gcm => &AES_256_GCM,
        };
        let unbound = UnboundKey::new(alg, dek)
            .map_err(|_| "failed to initialize AEAD key".to_string())?;
        Ok(FrameCipher::V2 {
            key: LessSafeKey::new(unbound),
            header_meta: [0x02, aead_alg.id(), kek_alg.id()],
        })
    }

    #[cfg(any(miri, target_family = "wasm"))]
    fn new_v2(_dek: &[u8; KEY_BYTES], _aead_alg: AeadAlgorithm, _kek_alg: KekAlgorithm) -> Result<Self, String> {
        Err("this needs the aws-lc-rs C library, which a browser build and Miri do not have".to_string())
    }

    fn seal(&self, prefix: &[u8; 8], counter: u32, plaintext: &[u8]) -> std::io::Result<Vec<u8>> {
        let mut nonce_bytes = [0u8; 12];
        nonce_bytes[..8].copy_from_slice(prefix);
        nonce_bytes[8..].copy_from_slice(&counter.to_le_bytes());
        match self {
            FrameCipher::V1ChaCha(c) => {
                let aad = counter.to_le_bytes();
                c.encrypt(
                    Nonce::from_slice(&nonce_bytes),
                    Payload {
                        msg: plaintext,
                        aad: &aad,
                    },
                )
                .map_err(|_| std::io::Error::other("snapshot encryption failed"))
            }
            #[cfg(not(any(miri, target_family = "wasm")))]
            FrameCipher::V2 { key, header_meta } => {
                let mut aad = [0u8; 7];
                aad[..4].copy_from_slice(&counter.to_le_bytes());
                aad[4..].copy_from_slice(header_meta);
                let mut buf = Vec::with_capacity(plaintext.len() + 16);
                buf.extend_from_slice(plaintext);
                key.seal_in_place_append_tag(
                    LcNonce::assume_unique_for_key(nonce_bytes),
                    Aad::from(&aad),
                    &mut buf,
                )
                .map_err(|_| std::io::Error::other("snapshot v2 encryption failed"))?;
                Ok(buf)
            }
        }
    }

    fn open(
        &self,
        prefix: &[u8; 8],
        counter: u32,
        mut sealed: Vec<u8>,
    ) -> std::io::Result<Vec<u8>> {
        let mut nonce_bytes = [0u8; 12];
        nonce_bytes[..8].copy_from_slice(prefix);
        nonce_bytes[8..].copy_from_slice(&counter.to_le_bytes());
        match self {
            FrameCipher::V1ChaCha(c) => {
                let aad = counter.to_le_bytes();
                c.decrypt(
                    Nonce::from_slice(&nonce_bytes),
                    Payload {
                        msg: &sealed,
                        aad: &aad,
                    },
                )
                .map_err(|_| {
                    std::io::Error::other(
                        "snapshot frame failed authentication: wrong key, or the file was altered",
                    )
                })
            }
            #[cfg(not(any(miri, target_family = "wasm")))]
            FrameCipher::V2 { key, header_meta } => {
                let mut aad = [0u8; 7];
                aad[..4].copy_from_slice(&counter.to_le_bytes());
                aad[4..].copy_from_slice(header_meta);
                let plain_len = key
                    .open_in_place(
                        LcNonce::assume_unique_for_key(nonce_bytes),
                        Aad::from(&aad),
                        &mut sealed,
                    )
                    .map_err(|_| {
                        std::io::Error::other(
                            "snapshot frame failed authentication: wrong key, or the file was altered",
                        )
                    })?
                    .len();
                sealed.truncate(plain_len);
                Ok(sealed)
            }
        }
    }
}

/// A writer that seals everything written to it into 64 KiB authenticated frames.
///
/// **`finish` must be called.** `Drop` cannot report an error, so a terminator
/// written from `Drop` would be a silent failure on a full disk -- and a
/// snapshot missing its terminator is one that will not import.
pub struct EncryptingWriter<W: Write> {
    inner: W,
    cipher: FrameCipher,
    prefix: [u8; 8],
    counter: u32,
    buf: Vec<u8>,
    finished: bool,
}

impl<W: Write> EncryptingWriter<W> {
    /// Seal using the `v1` (`SGSNAPENC\0\0\x01`, ChaCha20-Poly1305) format.
    pub fn new(mut inner: W, key: &[u8; KEY_BYTES]) -> Result<Self, String> {
        let mut prefix = [0u8; 8];
        os_random(&mut prefix)?;

        inner.write_all(MAGIC_V1).map_err(|e| e.to_string())?;
        inner.write_all(&prefix).map_err(|e| e.to_string())?;

        Ok(Self {
            inner,
            cipher: FrameCipher::V1ChaCha(ChaCha20Poly1305::new(Key::from_slice(key))),
            prefix,
            counter: 0,
            buf: Vec::with_capacity(FRAME),
            finished: false,
        })
    }

    /// Seal using the `v2` (`SGSNAPENC\0\0\x02`, `#2458`) crypto-agility header,
    /// supporting `ChaCha20-Poly1305` (`0x01`) or `AES-256-GCM` (`0x02`) and
    /// either a raw symmetric key (`0x00`) or hybrid `X25519 + ML-KEM-768`
    /// public-key DEK wrapping (`0x01`).
    pub fn new_v2(
        mut inner: W,
        aead_alg: AeadAlgorithm,
        recipient: &SnapshotEncryptionRecipient,
    ) -> Result<Self, String> {
        let mut prefix = [0u8; 8];
        os_random(&mut prefix)?;

        let (dek, kek_alg, wrapped_dek) = match recipient {
            SnapshotEncryptionRecipient::Symmetric(k) => (*k, KekAlgorithm::RawSymmetric, Vec::new()),
            SnapshotEncryptionRecipient::HybridPublic(pubkey) => {
                let mut random_dek = [0u8; KEY_BYTES];
                os_random(&mut random_dek)?;
                let wrapped = wrap_dek_hybrid(pubkey, &random_dek, aead_alg)?;
                (random_dek, KekAlgorithm::HybridX25519MlKem768, wrapped)
            }
        };

        let kek_len = u16::try_from(wrapped_dek.len())
            .map_err(|_| "wrapped DEK exceeds u16 header limit".to_string())?;
        inner.write_all(MAGIC_V2).map_err(|e| e.to_string())?;
        inner
            .write_all(&[aead_alg.id(), kek_alg.id()])
            .map_err(|e| e.to_string())?;
        inner
            .write_all(&kek_len.to_le_bytes())
            .map_err(|e| e.to_string())?;
        if !wrapped_dek.is_empty() {
            inner.write_all(&wrapped_dek).map_err(|e| e.to_string())?;
        }
        inner.write_all(&prefix).map_err(|e| e.to_string())?;

        Ok(Self {
            inner,
            cipher: FrameCipher::new_v2(&dek, aead_alg, kek_alg)?,
            prefix,
            counter: 0,
            buf: Vec::with_capacity(FRAME),
            finished: false,
        })
    }

    fn seal(&mut self, plaintext: &[u8]) -> std::io::Result<()> {
        let sealed = self.cipher.seal(&self.prefix, self.counter, plaintext)?;
        self.counter = self.counter.checked_add(1).ok_or_else(|| {
            std::io::Error::other("snapshot too large: frame counter would wrap")
        })?;
        self.inner.write_all(&(sealed.len() as u32).to_le_bytes())?;
        self.inner.write_all(&sealed)
    }

    /// Seal what is buffered, write the terminator, and return the inner writer.
    pub fn finish(mut self) -> std::io::Result<W> {
        if !self.buf.is_empty() {
            let pending = std::mem::take(&mut self.buf);
            self.seal(&pending)?;
        }
        self.seal(TERMINATOR)?;
        self.finished = true;
        self.inner.flush()?;
        let inner = unsafe { std::ptr::read(&self.inner) };
        std::mem::forget(self);
        Ok(inner)
    }
}

impl<W: Write> Write for EncryptingWriter<W> {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.buf.extend_from_slice(data);
        while self.buf.len() >= FRAME {
            let rest = self.buf.split_off(FRAME);
            let full = std::mem::replace(&mut self.buf, rest);
            self.seal(&full)?;
        }
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

impl<W: Write> Drop for EncryptingWriter<W> {
    fn drop(&mut self) {
        if !self.finished {
            tracing::error!(
                "encrypted snapshot dropped without finish(): no terminator was \
                 written, so this file will not import"
            );
        }
    }
}

/// A reader that opens frames written by [`EncryptingWriter`] (`v1` or `v2`).
pub struct DecryptingReader<R: Read> {
    head_tail: Vec<u8>,
    head_pos: usize,
    inner: R,
    cipher: FrameCipher,
    prefix: [u8; 8],
    counter: u32,
    buf: Vec<u8>,
    pos: usize,
    done: bool,
}

impl<R: Read> DecryptingReader<R> {
    /// Open using a raw 32-byte symmetric key (`v1`, or `v2` with `kek_alg_id == 0x00`).
    pub fn new(inner: R, key: &[u8; KEY_BYTES], head: &[u8]) -> Result<Self, String> {
        Self::with_decryption_key(inner, &SnapshotDecryptionKey::Symmetric(*key), head)
    }

    /// Open `v1` or `v2` using either a symmetric key or a hybrid
    /// `X25519 + ML-KEM-768` private key (`#2458`).
    pub fn with_decryption_key(
        inner: R,
        credential: &SnapshotDecryptionKey,
        head: &[u8],
    ) -> Result<Self, String> {
        if !looks_encrypted(head) {
            return Err("not an encrypted snapshot".to_string());
        }
        let version = head[MAGIC_PREFIX.len()];
        let mut chained = std::io::Cursor::new(head[MAGIC_V1.len()..].to_vec()).chain(inner);

        let (cipher, prefix) = match version {
            0x01 => {
                let SnapshotDecryptionKey::Symmetric(k) = credential else {
                    return Err(
                        "this snapshot is SGSNAPENC v1 (raw symmetric key), but a hybrid private key was supplied"
                            .to_string(),
                    );
                };
                let mut prefix = [0u8; 8];
                chained
                    .read_exact(&mut prefix)
                    .map_err(|e| format!("truncated encrypted snapshot header: {e}"))?;
                (
                    FrameCipher::V1ChaCha(ChaCha20Poly1305::new(Key::from_slice(k))),
                    prefix,
                )
            }
            0x02 => {
                let mut meta = [0u8; 4];
                chained
                    .read_exact(&mut meta)
                    .map_err(|e| format!("truncated encrypted snapshot v2 header: {e}"))?;
                let aead_alg = AeadAlgorithm::from_id(meta[0])?;
                let kek_alg = KekAlgorithm::from_id(meta[1])?;
                let kek_len = u16::from_le_bytes([meta[2], meta[3]]) as usize;

                let dek = match kek_alg {
                    KekAlgorithm::RawSymmetric => {
                        if kek_len != 0 {
                            return Err(format!(
                                "invalid SGSNAPENC v2 header: raw symmetric KEK expects kek_len 0, got {kek_len}"
                            ));
                        }
                        match credential {
                            SnapshotDecryptionKey::Symmetric(k) => *k,
                            SnapshotDecryptionKey::HybridPrivate(_) => {
                                return Err(
                                    "this snapshot uses a raw symmetric key (kek_alg_id=0x00), \
                                     but a hybrid private key was supplied"
                                        .to_string(),
                                )
                            }
                        }
                    }
                    KekAlgorithm::HybridX25519MlKem768 => {
                        let mut wrapped = vec![0u8; kek_len];
                        chained
                            .read_exact(&mut wrapped)
                            .map_err(|e| format!("truncated encrypted snapshot v2 wrapped_dek: {e}"))?;
                        match credential {
                            SnapshotDecryptionKey::HybridPrivate(priv_key) => {
                                unwrap_dek_hybrid(priv_key, &wrapped, aead_alg)?
                            }
                            SnapshotDecryptionKey::Symmetric(_) => {
                                return Err(
                                    "this snapshot's DEK is wrapped with hybrid X25519+ML-KEM-768 \
                                     (kek_alg_id=0x01); decrypt it first with `samyama snapshot-decrypt --decrypt-key <private key>`"
                                        .to_string(),
                                )
                            }
                        }
                    }
                };
                let mut prefix = [0u8; 8];
                chained
                    .read_exact(&mut prefix)
                    .map_err(|e| format!("truncated encrypted snapshot v2 nonce prefix: {e}"))?;
                (FrameCipher::new_v2(&dek, aead_alg, kek_alg)?, prefix)
            }
            other => {
                return Err(format!(
                    "unsupported encrypted snapshot format version {other} (supported: 1, 2)"
                ))
            }
        };

        let (cursor, inner) = into_parts(chained);
        let pos = cursor.position() as usize;
        let rem = cursor.into_inner();
        let head_tail = if pos < rem.len() {
            rem[pos..].to_vec()
        } else {
            Vec::new()
        };

        Ok(Self {
            head_tail,
            head_pos: 0,
            inner,
            cipher,
            prefix,
            counter: 0,
            buf: Vec::new(),
            pos: 0,
            done: false,
        })
    }

    fn read_raw_exact(&mut self, mut dst: &mut [u8]) -> std::io::Result<()> {
        if self.head_pos < self.head_tail.len() {
            let avail = self.head_tail.len() - self.head_pos;
            let take = avail.min(dst.len());
            dst[..take].copy_from_slice(&self.head_tail[self.head_pos..self.head_pos + take]);
            self.head_pos += take;
            dst = &mut dst[take..];
        }
        if !dst.is_empty() {
            self.inner.read_exact(dst)?;
        }
        Ok(())
    }

    /// Read and open one frame. `Ok(false)` at the terminator.
    fn next_frame(&mut self) -> std::io::Result<bool> {
        let mut len = [0u8; 4];
        match self.read_raw_exact(&mut len) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "encrypted snapshot ends without its terminator: it is truncated",
                ))
            }
            Err(e) => return Err(e),
        }
        let len = u32::from_le_bytes(len) as usize;
        if len == 0 || len > MAX_SEALED_FRAME {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("invalid encrypted snapshot frame length {len} (max {MAX_SEALED_FRAME})"),
            ));
        }
        let mut sealed = vec![0u8; len];
        if let Err(e) = self.read_raw_exact(&mut sealed) {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "encrypted snapshot frame is truncated before completion",
                ));
            }
            return Err(e);
        }

        let plain = self.cipher.open(&self.prefix, self.counter, sealed)?;
        self.counter = self.counter.wrapping_add(1);

        if plain == TERMINATOR {
            self.done = true;
            self.buf.clear();
            self.pos = 0;
            return Ok(false);
        }
        self.buf = plain;
        self.pos = 0;
        Ok(true)
    }
}

impl<R: Read> Read for DecryptingReader<R> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        loop {
            if self.pos < self.buf.len() {
                let n = (self.buf.len() - self.pos).min(out.len());
                out[..n].copy_from_slice(&self.buf[self.pos..self.pos + n]);
                self.pos += n;
                // Eagerly advance across the frame boundary when the current
                // frame is exhausted so single-member readers (such as
                // `flate2::read::GzDecoder`, which stops at the 8-byte gzip
                // trailer without issuing an extra EOF read) still authenticate
                // the trailing `"end"` terminator frame.
                if self.pos == self.buf.len() && !self.done {
                    self.next_frame()?;
                }
                return Ok(n);
            }
            if self.done {
                return Ok(0);
            }
            if !self.next_frame()? {
                return Ok(0);
            }
        }
    }
}

/// Unpack `std::io::Chain<Cursor<Vec<u8>>, R>` when `head` happened to carry
/// bytes beyond the v1/v2 header: if any tail bytes remain in `Cursor`, prepend
/// them into the first read via a small prefix buffer.
fn into_parts<R: Read>(chain: std::io::Chain<std::io::Cursor<Vec<u8>>, R>) -> (std::io::Cursor<Vec<u8>>, R) {
    chain.into_inner()
}

/// Stream-encrypt any plaintext `.sgsnap` reader into an `SGSNAPENC v2` writer.
pub fn encrypt_stream_v2(
    mut src: impl Read,
    dst: impl Write,
    aead_alg: AeadAlgorithm,
    recipient: &SnapshotEncryptionRecipient,
) -> Result<u64, String> {
    let mut enc = EncryptingWriter::new_v2(dst, aead_alg, recipient)?;
    let copied = std::io::copy(&mut src, &mut enc).map_err(|e| e.to_string())?;
    enc.finish().map_err(|e| e.to_string())?;
    Ok(copied)
}

/// Stream-decrypt any `SGSNAPENC` (`v1` or `v2`) reader into a plaintext writer.
pub fn decrypt_stream(
    mut src: impl Read,
    mut dst: impl Write,
    credential: &SnapshotDecryptionKey,
) -> Result<u64, String> {
    let mut head = [0u8; 12];
    let mut filled = 0usize;
    while filled < head.len() {
        match src.read(&mut head[filled..]).map_err(|e| e.to_string())? {
            0 => break,
            n => filled += n,
        }
    }
    let mut dec = DecryptingReader::with_decryption_key(src, credential, &head[..filled])?;
    let copied = std::io::copy(&mut dec, &mut dst).map_err(|e| e.to_string())?;
    dst.flush().map_err(|e| e.to_string())?;
    Ok(copied)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> [u8; KEY_BYTES] {
        [7u8; KEY_BYTES]
    }

    /// A symmetric key in a log line is the key. Both enums carry one.
    #[test]
    fn debug_output_never_prints_a_symmetric_key() {
        let k = [0xA7u8; KEY_BYTES];
        for shown in [
            format!("{:?}", SnapshotDecryptionKey::Symmetric(k)),
            format!("{:#?}", SnapshotDecryptionKey::Symmetric(k)),
            format!("{:?}", SnapshotEncryptionRecipient::Symmetric(k)),
            format!("{:#?}", SnapshotEncryptionRecipient::Symmetric(k)),
        ] {
            assert!(shown.contains("REDACTED"), "{shown}");
            assert!(!shown.contains("167") && !shown.to_lowercase().contains("a7"), "{shown}");
        }
    }

    fn seal(data: &[u8], k: &[u8; KEY_BYTES]) -> Vec<u8> {
        let mut w = EncryptingWriter::new(Vec::new(), k).expect("writer");
        w.write_all(data).expect("write");
        w.finish().expect("finish")
    }

    fn open(bytes: &[u8], k: &[u8; KEY_BYTES]) -> std::io::Result<Vec<u8>> {
        let head = bytes[..MAGIC_V1.len().min(bytes.len())].to_vec();
        let mut r = DecryptingReader::new(&bytes[head.len()..], k, &head)
            .map_err(std::io::Error::other)?;
        let mut out = Vec::new();
        r.read_to_end(&mut out)?;
        Ok(out)
    }

    #[test]
    fn a_round_trip_returns_the_bytes_that_went_in() {
        for len in [0usize, 1, 100, FRAME - 1, FRAME, FRAME + 1, FRAME * 3 + 7] {
            let data: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            let sealed = seal(&data, &key());
            assert_eq!(open(&sealed, &key()).expect("open"), data, "length {len}");
        }
    }

    #[test]
    fn the_ciphertext_does_not_contain_the_plaintext() {
        let data = b"the quick brown fox jumps over the lazy dog".repeat(100);
        let sealed = seal(&data, &key());
        assert!(
            !sealed.windows(16).any(|w| w == &data[..16]),
            "the plaintext is visible in the ciphertext"
        );
    }

    #[test]
    fn a_wrong_key_fails_rather_than_returning_rubbish() {
        let sealed = seal(b"secret", &key());
        let err = open(&sealed, &[9u8; KEY_BYTES]).expect_err("a wrong key must fail");
        assert!(err.to_string().contains("failed authentication"), "{err}");
    }

    #[test]
    fn an_altered_byte_fails() {
        let mut sealed = seal(b"secret payload", &key());
        let last = sealed.len() - 1;
        sealed[last] ^= 0x01;
        assert!(open(&sealed, &key()).is_err(), "a flipped bit must not open");
    }

    #[test]
    fn a_truncated_stream_fails_instead_of_returning_a_short_graph() {
        let data: Vec<u8> = (0..FRAME * 3).map(|i| (i % 251) as u8).collect();
        let sealed = seal(&data, &key());
        let cut = sealed.len() / 2;
        let err = open(&sealed[..cut], &key()).expect_err("a truncated stream must fail");
        assert!(
            err.to_string().contains("truncated")
                || err.kind() == std::io::ErrorKind::UnexpectedEof,
            "{err}"
        );
    }

    #[test]
    fn two_files_with_one_key_use_different_nonces() {
        let a = seal(b"same plaintext", &key());
        let b = seal(b"same plaintext", &key());
        assert_ne!(
            a[MAGIC_V1.len()..MAGIC_V1.len() + 8],
            b[MAGIC_V1.len()..MAGIC_V1.len() + 8],
            "the per-file nonce prefix repeated"
        );
        assert_ne!(a, b, "two sealings of the same bytes produced the same file");
    }

    #[test]
    fn the_magic_identifies_an_encrypted_file_and_nothing_else() {
        let sealed = seal(b"x", &key());
        assert!(looks_encrypted(&sealed));
        assert!(looks_encrypted(b"SGSNAPENC\0\0\x02rest"));
        assert!(!looks_encrypted(b"\x1f\x8b\x08\x00 gzip header here"));
        assert!(!looks_encrypted(b""));
        assert!(!looks_encrypted(b"SGSNAP"));
    }

    #[test]
    fn a_key_file_may_be_raw_or_hex() {
        let dir = std::env::temp_dir().join(format!("samyama-key-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");

        let raw_path = dir.join("raw.key");
        std::fs::write(&raw_path, [3u8; KEY_BYTES]).expect("write");
        assert_eq!(read_key(&raw_path).expect("raw"), [3u8; KEY_BYTES]);

        let hex_path = dir.join("hex.key");
        std::fs::write(&hex_path, "03".repeat(KEY_BYTES) + "\n").expect("write");
        assert_eq!(read_key(&hex_path).expect("hex"), [3u8; KEY_BYTES]);

        let bad_path = dir.join("bad.key");
        std::fs::write(&bad_path, "too short").expect("write");
        assert!(read_key(&bad_path).is_err());
    }

    #[test]
    fn a_generated_key_is_hex_of_the_right_length_and_not_constant() {
        let a = generate_key().expect("key");
        let b = generate_key().expect("key");
        assert_eq!(a.len(), KEY_BYTES * 2);
        assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
        assert_ne!(a, b, "two generated keys were identical");
    }

    #[test]
    fn data_larger_than_a_frame_round_trips_through_several_frames() {
        let k = key();
        let data: Vec<u8> = (0..(2 * FRAME + 123)).map(|i| (i % 251) as u8).collect();
        let mut w = EncryptingWriter::new(Vec::new(), &k).unwrap();
        w.write_all(&data).unwrap();
        w.flush().unwrap();
        let sealed = w.finish().unwrap();
        assert!(sealed.len() > data.len() + 4 * (4 + 16));

        let head_len = MAGIC_V1.len() + 3;
        let mut r = DecryptingReader::new(&sealed[head_len..], &k, &sealed[..head_len]).unwrap();
        let mut out = Vec::new();
        r.read_to_end(&mut out).unwrap();
        assert_eq!(out, data);
        let mut more = [0u8; 8];
        assert_eq!(
            r.read(&mut more).unwrap(),
            0,
            "stays at the end after the terminator"
        );
    }

    #[test]
    fn a_plain_head_is_refused_by_the_decrypting_reader() {
        assert!(!looks_encrypted(b"\x1f\x8b\x08 gzip"));
        let err = DecryptingReader::new(&b""[..], &key(), b"\x1f\x8b\x08 plain gzip")
            .err()
            .unwrap();
        assert_eq!(err, "not an encrypted snapshot");
    }

    #[test]
    fn a_header_cut_inside_the_prefix_is_truncated() {
        let sealed = seal(b"x", &key());
        let head = &sealed[..MAGIC_V1.len()];
        let err = DecryptingReader::new(&sealed[MAGIC_V1.len()..MAGIC_V1.len() + 2], &key(), head)
            .err()
            .unwrap();
        assert!(err.contains("truncated encrypted snapshot header"), "{err}");
    }

    #[test]
    fn a_writer_dropped_without_finish_leaves_a_file_that_does_not_import() {
        let mut buf = Vec::new();
        {
            let mut w = EncryptingWriter::new(&mut buf, &key()).unwrap();
            w.write_all(b"some rows").unwrap();
        }
        assert_eq!(
            buf.len(),
            MAGIC_V1.len() + 8,
            "only the header reached the file"
        );
        let err = open(&buf, &key()).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);
        assert!(err.to_string().contains("truncated"), "{err}");
    }
}
