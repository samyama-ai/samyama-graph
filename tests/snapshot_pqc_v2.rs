//! `SGSNAPENC v2` crypto-agility header & hybrid `X25519 + ML-KEM-768` KEK
//! wrapping tests (#2458, REL-09).
//!
//! Verifies:
//! 1. Wire header layout of `SGSNAPENC\0\0\x02` (`magic`, `aead_alg_id`,
//!    `kek_alg_id`, `kek_len`, `wrapped_dek`, `prefix`, and authenticated frames).
//! 2. Both AEAD ciphers (`ChaCha20-Poly1305` `0x01` and `AES-256-GCM` `0x02`)
//!    with both KEK modes (`RawSymmetric` `0x00` and `HybridX25519MlKem768` `0x01`)
//!    round-trip real multi-frame graphs cleanly.
//! 3. Cross-version compatibility: unencrypted `.sgsnap`, `SGSNAPENC\0\0\x01`,
//!    and `SGSNAPENC\0\0\x02` all load cleanly through `import_tenant_with_decryption_key`.
//! 4. Security properties: header downgrade/tampering (`aead_alg_id` bit flip),
//!    ciphertext tampering, stream truncation, and wrong symmetric/hybrid keys
//!    are all rejected with zero partial rows left in `GraphStore`.
//! 5. CLI workflow: `samyama snapshot-keygen --hybrid-pqc`,
//!    `samyama snapshot-encrypt --encrypt-pubkey`, and
//!    `samyama snapshot-decrypt --decrypt-key`.

use std::process::Command;

use samyama::graph::{GraphStore, PropertyValue};
use samyama::snapshot::encryption::{
    generate_hybrid_keypair, looks_encrypted, AeadAlgorithm, DecryptingReader, EncryptingWriter,
    SnapshotDecryptionKey, SnapshotEncryptionRecipient, HYBRID_WRAPPED_DEK_BYTES, KEY_BYTES,
    MAGIC_V1, MAGIC_V2,
};
use samyama::snapshot::{
    export_tenant, export_tenant_encrypted, export_tenant_encrypted_v2,
    import_tenant_with_decryption_key, WriteOptions,
};

fn build_graph() -> GraphStore {
    let mut s = GraphStore::new();
    let mut ids = Vec::new();
    // Large enough to span multiple 64 KiB encryption frames after gzip.
    for i in 0..1_200i64 {
        let n = s.create_node("Record");
        let payload = format!("archival-biomedical-record-{i:05}-{}", "x".repeat(96));
        s.set_node_property("default", n, "payload", PropertyValue::String(payload))
            .unwrap();
        s.set_node_property("default", n, "seq", PropertyValue::Integer(i))
            .unwrap();
        ids.push(n);
    }
    for w in ids.windows(2) {
        s.create_edge(w[0], w[1], "FOLLOWS").unwrap();
    }
    s
}

#[test]
fn sgsnapenc_v2_wire_layout_and_cross_version_round_trips() {
    let source = build_graph();
    let sym_key = [0x5Au8; KEY_BYTES];
    let (pub_key, priv_key) = generate_hybrid_keypair().expect("generate hybrid PQC keypair");

    // 1. Plaintext and v1 still load cleanly through the unified v1/v2 reader.
    let mut plain = Vec::new();
    export_tenant(&source, &mut plain).unwrap();
    assert!(!looks_encrypted(&plain));
    let mut dst_plain = GraphStore::new();
    import_tenant_with_decryption_key(&mut dst_plain, &plain[..], None).unwrap();
    assert_eq!(dst_plain.node_count(), source.node_count());
    assert_eq!(dst_plain.edge_count(), source.edge_count());

    let mut v1 = Vec::new();
    export_tenant_encrypted(&source, &mut v1, &sym_key).unwrap();
    assert_eq!(&v1[..12], MAGIC_V1);
    assert!(looks_encrypted(&v1));
    let mut dst_v1 = GraphStore::new();
    import_tenant_with_decryption_key(
        &mut dst_v1,
        &v1[..],
        Some(&SnapshotDecryptionKey::Symmetric(sym_key)),
    )
    .unwrap();
    assert_eq!(dst_v1.node_count(), source.node_count());

    // 2. All 4 v2 combinations: {ChaCha20-Poly1305, AES-256-GCM} x {RawSymmetric, HybridX25519MlKem768}
    for aead in [AeadAlgorithm::ChaCha20Poly1305, AeadAlgorithm::Aes256Gcm] {
        // 2a. Raw symmetric KEK (`kek_alg_id == 0x00`, `kek_len == 0`)
        let mut v2_sym = Vec::new();
        export_tenant_encrypted_v2(
            &source,
            &mut v2_sym,
            aead,
            &SnapshotEncryptionRecipient::Symmetric(sym_key),
            &WriteOptions::default(),
        )
        .unwrap();
        assert_eq!(&v2_sym[..12], MAGIC_V2);
        assert_eq!(v2_sym[12], aead.id());
        assert_eq!(v2_sym[13], 0x00);
        assert_eq!(u16::from_le_bytes([v2_sym[14], v2_sym[15]]), 0);
        assert!(!v2_sym.windows(6).any(|w| w == b"Record"));

        let mut dst_sym = GraphStore::new();
        import_tenant_with_decryption_key(
            &mut dst_sym,
            &v2_sym[..],
            Some(&SnapshotDecryptionKey::Symmetric(sym_key)),
        )
        .unwrap();
        assert_eq!(dst_sym.node_count(), source.node_count());
        assert_eq!(dst_sym.edge_count(), source.edge_count());

        // 2b. Hybrid X25519 + ML-KEM-768 KEK (`kek_alg_id == 0x01`, `kek_len == 1180`)
        let mut v2_pqc = Vec::new();
        export_tenant_encrypted_v2(
            &source,
            &mut v2_pqc,
            aead,
            &SnapshotEncryptionRecipient::HybridPublic(pub_key.clone()),
            &WriteOptions::default(),
        )
        .unwrap();
        assert_eq!(&v2_pqc[..12], MAGIC_V2);
        assert_eq!(v2_pqc[12], aead.id());
        assert_eq!(v2_pqc[13], 0x01);
        assert_eq!(
            u16::from_le_bytes([v2_pqc[14], v2_pqc[15]]) as usize,
            HYBRID_WRAPPED_DEK_BYTES
        );
        assert!(!v2_pqc.windows(6).any(|w| w == b"Record"));

        let mut dst_pqc = GraphStore::new();
        import_tenant_with_decryption_key(
            &mut dst_pqc,
            &v2_pqc[..],
            Some(&SnapshotDecryptionKey::HybridPrivate(priv_key.clone())),
        )
        .unwrap();
        assert_eq!(dst_pqc.node_count(), source.node_count());
        assert_eq!(dst_pqc.edge_count(), source.edge_count());
    }
}

#[test]
fn sgsnapenc_v2_rejects_wrong_keys_tampering_header_downgrade_and_truncation() {
    let source = build_graph();
    let (pub1, priv1) = generate_hybrid_keypair().unwrap();
    let (_pub2, priv2) = generate_hybrid_keypair().unwrap();

    let mut sealed = Vec::new();
    export_tenant_encrypted_v2(
        &source,
        &mut sealed,
        AeadAlgorithm::Aes256Gcm,
        &SnapshotEncryptionRecipient::HybridPublic(pub1),
        &WriteOptions::default(),
    )
    .unwrap();

    // 1. Wrong hybrid private key fails cleanly and leaves 0 nodes.
    let mut dst = GraphStore::new();
    assert!(import_tenant_with_decryption_key(
        &mut dst,
        &sealed[..],
        Some(&SnapshotDecryptionKey::HybridPrivate(priv2)),
    )
    .is_err());
    assert_eq!(dst.node_count(), 0);

    // 2. Supplying a symmetric key for a hybrid-wrapped file gives a clear error.
    let err = import_tenant_with_decryption_key(
        &mut dst,
        &sealed[..],
        Some(&SnapshotDecryptionKey::Symmetric([9u8; KEY_BYTES])),
    )
    .unwrap_err();
    assert!(err.to_string().contains("X25519+ML-KEM-768"), "{err}");

    // 3. Flipping `aead_alg_id` in the unencrypted header (0x02 -> 0x01) is caught by KEK HKDF + AAD binding!
    let mut downgraded = sealed.clone();
    downgraded[12] = AeadAlgorithm::ChaCha20Poly1305.id();
    assert!(import_tenant_with_decryption_key(
        &mut dst,
        &downgraded[..],
        Some(&SnapshotDecryptionKey::HybridPrivate(priv1.clone())),
    )
    .is_err());
    assert_eq!(dst.node_count(), 0);

    // 4. Flipping a bit in the wrapped_dek KEM ciphertext fails authentication.
    let mut bad_kem = sealed.clone();
    bad_kem[64] ^= 0x80;
    assert!(import_tenant_with_decryption_key(
        &mut dst,
        &bad_kem[..],
        Some(&SnapshotDecryptionKey::HybridPrivate(priv1.clone())),
    )
    .is_err());
    assert_eq!(dst.node_count(), 0);

    // 5. Flipping a bit in the frame body fails AEAD tag check.
    let mut bad_body = sealed.clone();
    let tail_idx = bad_body.len() - 5;
    bad_body[tail_idx] ^= 0x01;
    assert!(import_tenant_with_decryption_key(
        &mut dst,
        &bad_body[..],
        Some(&SnapshotDecryptionKey::HybridPrivate(priv1.clone())),
    )
    .is_err());
    assert_eq!(dst.node_count(), 0);

    // 6. Truncating before the explicit terminator frame fails cleanly.
    let cut = sealed.len() - 32;
    let err = import_tenant_with_decryption_key(
        &mut dst,
        &sealed[..cut],
        Some(&SnapshotDecryptionKey::HybridPrivate(priv1)),
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("truncated") || err.to_string().contains("eof"),
        "{err}"
    );
    assert_eq!(dst.node_count(), 0);

    // 7. Partial `head` > 12 bytes passed into `DecryptingReader::with_decryption_key` works seamlessly.
    let sym = [0x33u8; KEY_BYTES];
    let mut w = EncryptingWriter::new_v2(
        Vec::new(),
        AeadAlgorithm::Aes256Gcm,
        &SnapshotEncryptionRecipient::Symmetric(sym),
    )
    .unwrap();
    use std::io::{Read, Write};
    w.write_all(b"hello pqc v2").unwrap();
    let bytes = w.finish().unwrap();
    let mut r = DecryptingReader::with_decryption_key(
        &bytes[18..],
        &SnapshotDecryptionKey::Symmetric(sym),
        &bytes[..18],
    )
    .unwrap();
    let mut out = Vec::new();
    r.read_to_end(&mut out).unwrap();
    assert_eq!(out, b"hello pqc v2");
}

#[test]
fn cli_snapshot_keygen_encrypt_pubkey_and_decrypt_key_workflow() {
    let dir = tempfile::tempdir().unwrap();
    let pub_path = dir.path().join("archive.pub");
    let priv_path = dir.path().join("archive.key");
    let plain_path = dir.path().join("graph.sgsnap");
    let enc_path = dir.path().join("graph.sgsnap.enc");
    let dec_path = dir.path().join("restored.sgsnap");

    let source = build_graph();
    samyama::snapshot::write_file(&source, &plain_path, &WriteOptions::default()).unwrap();
    let original_bytes = std::fs::read(&plain_path).unwrap();

    let bin = env!("CARGO_BIN_EXE_samyama");

    // 1. Generate hybrid X25519 + ML-KEM-768 keypair.
    let out = Command::new(bin)
        .args([
            "snapshot-keygen",
            "--hybrid-pqc",
            "--out-public",
            pub_path.to_str().unwrap(),
            "--out-private",
            priv_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );

    // 2. Encrypt using ONLY the public key (`--encrypt-pubkey`) + `--aead aes-256-gcm`.
    let out = Command::new(bin)
        .args([
            "snapshot-encrypt",
            plain_path.to_str().unwrap(),
            enc_path.to_str().unwrap(),
            "--encrypt-pubkey",
            pub_path.to_str().unwrap(),
            "--aead",
            "aes-256-gcm",
        ])
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let enc_bytes = std::fs::read(&enc_path).unwrap();
    assert_eq!(&enc_bytes[..12], MAGIC_V2);
    assert_eq!(enc_bytes[12], AeadAlgorithm::Aes256Gcm.id());
    assert_eq!(enc_bytes[13], 0x01);

    // 3. Decrypt using `--decrypt-key` and verify exact byte parity with `original_bytes`.
    let out = Command::new(bin)
        .args([
            "snapshot-decrypt",
            enc_path.to_str().unwrap(),
            dec_path.to_str().unwrap(),
            "--decrypt-key",
            priv_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let decrypted_bytes = std::fs::read(&dec_path).unwrap();
    assert_eq!(decrypted_bytes, original_bytes);
}

fn samyama(args: &[&std::path::Path]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_samyama")).args(args).output().unwrap()
}

/// Neither command may destroy its input, or a file already at its output path.
#[test]
fn cli_encrypt_and_decrypt_never_destroy_an_existing_file() {
    use std::path::Path;
    let dir = tempfile::tempdir().unwrap();
    let (snap, key, wrong) = (
        dir.path().join("g.sgsnap"),
        dir.path().join("k"),
        dir.path().join("wrong"),
    );
    samyama::snapshot::write_file(&build_graph(), &snap, &WriteOptions::default()).unwrap();
    std::fs::write(&key, [7u8; KEY_BYTES]).unwrap();
    std::fs::write(&wrong, [8u8; KEY_BYTES]).unwrap();
    let plain = std::fs::read(&snap).unwrap();

    // In place, spelled two ways.
    let dotted = dir.path().join(".").join("g.sgsnap");
    for out_path in [&snap, &dotted] {
        let out = samyama(&[Path::new("snapshot-encrypt"), &snap, out_path, Path::new("--key"), &key]);
        assert_eq!(std::fs::read(&snap).unwrap(), plain, "the only copy was destroyed");
        assert_ne!(out.status.code(), Some(0), "an in-place encrypt must be refused");
    }

    let enc = dir.path().join("g.enc");
    let out = samyama(&[Path::new("snapshot-encrypt"), &snap, &enc, Path::new("--key"), &key]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let sealed = std::fs::read(&enc).unwrap();
    let out = samyama(&[Path::new("snapshot-decrypt"), &enc, &enc, Path::new("--decrypt-key"), &key]);
    assert_ne!(out.status.code(), Some(0));
    assert_eq!(std::fs::read(&enc).unwrap(), sealed);

    // A wrong key leaves what was at the output path, and no temporary file.
    let kept = dir.path().join("kept.sgsnap");
    std::fs::write(&kept, b"keep me").unwrap();
    let out = samyama(&[Path::new("snapshot-decrypt"), &enc, &kept, Path::new("--decrypt-key"), &wrong]);
    assert_ne!(out.status.code(), Some(0));
    assert_eq!(std::fs::read(&kept).ok().as_deref(), Some(&b"keep me"[..]));
    let left = std::fs::read_dir(dir.path())
        .unwrap()
        .filter(|e| e.as_ref().unwrap().file_name().to_string_lossy().ends_with(".tmp"))
        .count();
    assert_eq!(left, 0, "temporary files left behind");
}

/// A private key is readable by its owner only, and is never replaced.
#[test]
fn cli_keygen_writes_an_owner_only_key_and_refuses_to_replace_one() {
    use std::path::Path;
    let dir = tempfile::tempdir().unwrap();
    let (public, private) = (dir.path().join("a.pub"), dir.path().join("a.key"));
    let keygen = |p: &Path| {
        samyama(&[
            Path::new("snapshot-keygen"),
            Path::new("--hybrid-pqc"),
            Path::new("--out-public"),
            p,
            Path::new("--out-private"),
            &private,
        ])
    };
    assert_eq!(keygen(&public).status.code(), Some(0));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&private).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "private key mode is {mode:o}");
    }
    let first = std::fs::read(&private).unwrap();
    assert_ne!(keygen(&dir.path().join("b.pub")).status.code(), Some(0));
    assert_eq!(std::fs::read(&private).unwrap(), first, "the private key was replaced");

    // A public key that cannot be created leaves no orphan private key.
    std::fs::remove_file(&private).unwrap();
    assert_ne!(keygen(&public).status.code(), Some(0));
    assert!(!private.exists());
}

/// A key file of non-ASCII text is an error, not a panic on a char boundary.
#[test]
fn a_non_ascii_key_file_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("k");
    std::fs::write(&path, format!("a{}bcd", "\u{20ac}".repeat(20))).unwrap();
    assert!(samyama::snapshot::encryption::read_key(&path).is_err());
}
