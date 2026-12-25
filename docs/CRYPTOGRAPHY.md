# Cryptography

Which primitives the server uses, where, and what checks each claim. Every row
below names the test or source that backs it; anything not backed is listed
under [What is not claimed](#what-is-not-claimed) rather than here.

We do not implement primitives. Each one comes from an audited library:
aws-lc-rs (through rustls) for TLS, RustCrypto crates for the rest, and `ring`
for Ed25519.

## Transport: TLS on the HTTP listener (REL-09, #2457)

Off by default; on with `--tls-cert` and `--tls-key` (see
[DATA-HANDLING.md](./DATA-HANDLING.md)). The RESP port does not serve TLS.

| What | Value | Checked by |
|---|---|---|
| Library | `rustls` 0.23 on the `aws-lc-rs` provider, named explicitly in `tls_acceptor` (`src/http/server.rs`) | `tests/tls_pqc.rs` |
| Protocol versions | TLS 1.3 and TLS 1.2 (rustls's safe defaults) | — |
| Key exchange, TLS 1.3 | **`X25519MLKEM768`** (X25519 + ML-KEM-768, FIPS 203) when the client offers it | `a_default_client_negotiates_hybrid_x25519mlkem768_over_tls13`, `a_client_offering_only_the_hybrid_group_is_served` |
| Classical fallback | `X25519`, `secp256r1`, `secp384r1` for clients without ML-KEM | `a_classical_x25519_client_still_connects`, `a_classical_p256_client_still_connects` |
| Certificate verification | Clients must verify; there is no self-signed fallback | `tests/http_serves_tls.rs` |

**Group order.** rustls's server takes the first group *the client* lists that
it supports, so what is negotiated depends on the client. rustls's
`prefer-post-quantum` feature puts the hybrid group first in the provider's
default list; every crate that brings rustls in here turns default features
off, which dropped it, so the crate is named in `Cargo.toml` only to turn it
back on. With it, both a rustls client of this server and our own outbound
HTTPS (reqwest: NLQ, embeddings, downloads) offer `X25519MLKEM768` first.
`the_default_provider_offers_the_hybrid_group_first` fails if it is lost.

Post-quantum protection applies to TLS 1.3 only. A TLS 1.2 connection uses a
classical group.

## Guards against a silent downgrade

- `tests/tls_pqc.rs` reads the negotiated group off a real loopback handshake.
  A provider or feature change that makes the server or the default client
  settle on a classical group fails it.
- `deny.toml` refuses rustls's `ring` feature. `ring` has no ML-KEM, and with
  both providers compiled in rustls stops choosing a default and panics in
  `ClientConfig::builder()`. The `ring` crate itself stays: it signs agent
  grants.
- `deny.toml` bans the `rsa` crate (RUSTSEC-2023-0071, non-constant-time
  private-key operations, no fixed release). Nothing in the tree uses it.

## At rest: encrypted snapshots

| What | Value | Source |
|---|---|---|
| Cipher | ChaCha20-Poly1305, 256-bit key | `src/snapshot/encryption.rs` |
| Key | 32 raw bytes or 64 hex characters from a file; used directly, not derived from a password | `read_key` |
| Nonce | 8-byte random per-file prefix + 4-byte frame counter | module docs |
| Framing | 64 KiB frames, sealed terminator frame so truncation is detected | module docs |

The live RocksDB data directory is **not** encrypted.

## Credentials and signatures

| What | Value | Source |
|---|---|---|
| Machine tokens | SHA-256 of the token, compared to the stored digest | `src/auth.rs` |
| Passwords | Argon2id (`argon2` 0.5 defaults: v19, m=19456 KiB, t=2, p=1) | `src/auth.rs`, `src/main.rs` |
| Agent capability grants | Ed25519 via `ring` | `src/auth/grant.rs` |

## What is not claimed

- **No JWT or HS256.** Nothing in this repository issues or verifies JWTs.
- **No FIPS-validated mode.** rustls's `fips` feature is not enabled; ML-KEM
  here is the FIPS 203 algorithm, not a FIPS 140-3 validated module.
- **No TLS on RESP**, and no encryption of the live store, as above.
- **The server does not override the client's order.** A client that lists a
  classical group first gets a classical group.

## Related

- [DATA-HANDLING.md](./DATA-HANDLING.md) — the TLS, authentication and
  snapshot-encryption flags.
- [SUPPLY-CHAIN.md](./SUPPLY-CHAIN.md) — `cargo deny` and release attestations.
