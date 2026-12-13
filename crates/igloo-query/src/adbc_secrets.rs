//! Authenticated envelopes for ADBC configuration secrets.

use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, CHACHA20_POLY1305, NONCE_LEN};

use crate::config::{validate_source_name, Secret};
use crate::errors::{IglooError, Result};

pub const KEY_ENV: &str = "IGLOO_ADBC_SECRET_KEY";
pub const MAX_SECRET_BYTES: usize = 65536;
pub const ENVELOPE_PREFIX: &str = "igloo-aead:";

const VERSION: &str = "v1";
const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";
const INVALID_KEY: &str = "IGLOO_ADBC_SECRET_KEY must contain exactly 64 hexadecimal digits";
const INVALID_CONTEXT: &str = "invalid ADBC secret source, group, or field";
const INVALID_ENVELOPE: &str = "invalid ADBC secret envelope";
const OPEN_FAILED: &str = "ADBC secret authentication failed";

/// Encrypts a UTF-8 secret for a specific ADBC configuration field.
pub fn encrypt(
    key: &Secret,
    source: &str,
    group: &str,
    field: &str,
    cleartext: &Secret,
) -> Result<String> {
    let cleartext = cleartext.expose().as_bytes();
    if cleartext.len() > MAX_SECRET_BYTES {
        return Err(config_error("ADBC secret exceeds the maximum size"));
    }
    let aad = associated_data(source, group, field)?;
    let key = aead_key(key)?;
    let mut nonce = [0; NONCE_LEN];
    getrandom::fill(&mut nonce)
        .map_err(|_| config_error("could not generate an ADBC secret nonce"))?;

    let mut sealed = Vec::with_capacity(cleartext.len() + CHACHA20_POLY1305.tag_len());
    sealed.extend_from_slice(cleartext);
    key.seal_in_place_append_tag(
        Nonce::assume_unique_for_key(nonce),
        Aad::from(aad),
        &mut sealed,
    )
    .map_err(|_| config_error("ADBC secret encryption failed"))?;

    let mut envelope = String::with_capacity(
        ENVELOPE_PREFIX.len() + VERSION.len() + 1 + 2 * (NONCE_LEN + sealed.len()),
    );
    envelope.push_str(ENVELOPE_PREFIX);
    envelope.push_str(VERSION);
    envelope.push(':');
    for byte in nonce.into_iter().chain(sealed) {
        envelope.push(char::from(HEX_DIGITS[(byte >> 4) as usize]));
        envelope.push(char::from(HEX_DIGITS[(byte & 0xf) as usize]));
    }
    Ok(envelope)
}

/// Authenticates and decrypts an envelope for its original ADBC configuration field.
pub fn decrypt(
    key: &Secret,
    source: &str,
    group: &str,
    field: &str,
    ciphertext: &Secret,
) -> Result<Secret> {
    let (version, encoded) = ciphertext
        .expose()
        .strip_prefix(ENVELOPE_PREFIX)
        .and_then(|envelope| envelope.split_once(':'))
        .ok_or_else(|| config_error(INVALID_ENVELOPE))?;
    if version != VERSION {
        return Err(config_error("unsupported ADBC secret envelope version"));
    }

    let overhead = NONCE_LEN + CHACHA20_POLY1305.tag_len();
    if !(2 * overhead..=2 * (overhead + MAX_SECRET_BYTES)).contains(&encoded.len())
        || !encoded.len().is_multiple_of(2)
        || encoded.bytes().any(|digit| digit.is_ascii_uppercase())
    {
        return Err(config_error(INVALID_ENVELOPE));
    }
    let aad = associated_data(source, group, field)?;
    let key = aead_key(key)?;
    let mut envelope = vec![0; encoded.len() / 2];
    decode_hex(encoded.as_bytes(), &mut envelope).ok_or_else(|| config_error(INVALID_ENVELOPE))?;
    let nonce = Nonce::try_assume_unique_for_key(&envelope[..NONCE_LEN])
        .map_err(|_| config_error(INVALID_ENVELOPE))?;
    let cleartext_len = key
        .open_within(nonce, Aad::from(aad), &mut envelope, NONCE_LEN..)
        .map_err(|_| config_error(OPEN_FAILED))?
        .len();
    envelope.truncate(cleartext_len);
    String::from_utf8(envelope)
        .map(Secret::new)
        .map_err(|_| config_error("ADBC secret must be valid UTF-8"))
}

fn associated_data(source: &str, group: &str, field: &str) -> Result<String> {
    validate_source_name(source).map_err(|_| config_error(INVALID_CONTEXT))?;
    if !matches!(group, "uri" | "options" | "connection_options")
        || (group == "uri" && field != "uri")
        || field.is_empty()
        || field.contains('\0')
    {
        return Err(config_error(INVALID_CONTEXT));
    }

    // Each validated component is NUL-free, so the separators make the field
    // identity unambiguous across sources, groups, fields, and envelope versions.
    Ok(format!(
        "{ENVELOPE_PREFIX}{VERSION}\0{source}\0{group}\0{field}"
    ))
}

fn aead_key(key: &Secret) -> Result<LessSafeKey> {
    let mut decoded = [0; 32];
    decode_hex(key.expose().as_bytes(), &mut decoded).ok_or_else(|| config_error(INVALID_KEY))?;
    UnboundKey::new(&CHACHA20_POLY1305, &decoded)
        .map(LessSafeKey::new)
        .map_err(|_| config_error(INVALID_KEY))
}

fn decode_hex(encoded: &[u8], decoded: &mut [u8]) -> Option<()> {
    if encoded.len() != 2 * decoded.len() {
        return None;
    }

    fn digit(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        }
    }

    let (pairs, _) = encoded.as_chunks::<2>();
    for (&[high, low], output) in pairs.iter().zip(decoded) {
        *output = (digit(high)? << 4) | digit(low)?;
    }
    Some(())
}

fn config_error(message: &'static str) -> IglooError {
    IglooError::Config(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_key() -> Secret {
        Secret::new("ab".repeat(32))
    }

    #[test]
    fn round_trips_utf8_at_supported_sizes() {
        let key = test_key();
        let uppercase = Secret::new(key.expose().to_ascii_uppercase());
        for payload in [
            "".into(),
            "tøken 🔑\n\0".into(),
            "é".repeat(MAX_SECRET_BYTES / 2),
        ] {
            let cleartext = Secret::new(payload);
            let envelope = encrypt(&key, "warehouse", "uri", "uri", &cleartext).unwrap();
            let payload_hex = envelope.strip_prefix("igloo-aead:v1:").unwrap();
            assert_eq!(
                payload_hex.len(),
                2 * (NONCE_LEN + CHACHA20_POLY1305.tag_len() + cleartext.expose().len())
            );
            assert!(payload_hex.bytes().all(|byte| HEX_DIGITS.contains(&byte)));
            let opened = decrypt(
                &uppercase,
                "warehouse",
                "uri",
                "uri",
                &Secret::new(envelope),
            )
            .unwrap();
            assert_eq!(opened.expose(), cleartext.expose());
        }
    }

    #[test]
    fn encrypts_each_time_with_a_fresh_nonce() {
        let key = test_key();
        let cleartext = Secret::new("same value");
        let encrypt_once =
            || encrypt(&key, "warehouse", "options", "password", &cleartext).unwrap();
        let first = encrypt_once();
        let second = encrypt_once();
        let nonce_hex = "igloo-aead:v1:".len()..("igloo-aead:v1:".len() + 2 * NONCE_LEN);
        assert_ne!(first[nonce_hex.clone()], second[nonce_hex]);
    }

    #[test]
    fn rejects_wrong_keys_and_changes_to_nonce_ciphertext_or_tag() {
        let key = test_key();
        let envelope = encrypt(&key, "warehouse", "uri", "uri", &Secret::new("secret")).unwrap();
        let wrong_key = Secret::new("cd".repeat(32));
        let err = decrypt(
            &wrong_key,
            "warehouse",
            "uri",
            "uri",
            &Secret::new(&envelope),
        )
        .unwrap_err();
        assert!(matches!(err, IglooError::Config(message) if message == OPEN_FAILED));

        let hex_start = "igloo-aead:v1:".len();
        for pos in [hex_start, hex_start + NONCE_LEN * 2, envelope.len() - 1] {
            let mut tampered = envelope.clone();
            let replacement = if envelope.as_bytes()[pos] == b'0' {
                "1"
            } else {
                "0"
            };
            tampered.replace_range(pos..pos + 1, replacement);
            let err = decrypt(&key, "warehouse", "uri", "uri", &Secret::new(tampered)).unwrap_err();
            assert!(matches!(err, IglooError::Config(message) if message == OPEN_FAILED));
        }
    }

    #[test]
    fn binds_envelope_to_source_group_and_field() {
        let key = test_key();
        let cleartext = Secret::new("value");
        let envelope =
            Secret::new(encrypt(&key, "warehouse", "options", "password", &cleartext).unwrap());
        for (source, group, field) in [
            ("another_source", "options", "password"),
            ("warehouse", "connection_options", "password"),
            ("warehouse", "options", "other_password"),
        ] {
            let err = decrypt(&key, source, group, field, &envelope).unwrap_err();
            assert!(matches!(err, IglooError::Config(message) if message == OPEN_FAILED));
        }
    }

    #[test]
    fn rejects_invalid_context() {
        let key = test_key();
        let cleartext = Secret::new("value");
        let envelope = Secret::new(encrypt(&key, "warehouse", "uri", "uri", &cleartext).unwrap());
        for (source, group, field) in [
            ("", "uri", "uri"),
            ("datafusion", "uri", "uri"),
            ("bad\0source", "uri", "uri"),
            ("warehouse", "", "uri"),
            ("warehouse", "options\0", "uri"),
            ("warehouse", "unknown", "uri"),
            ("warehouse", "uri", "password"),
            ("warehouse", "options", ""),
            ("warehouse", "options", "a\0bc"),
        ] {
            for err in [
                encrypt(&key, source, group, field, &cleartext).unwrap_err(),
                decrypt(&key, source, group, field, &envelope).unwrap_err(),
            ] {
                assert!(matches!(err, IglooError::Config(message) if message == INVALID_CONTEXT));
            }
        }
    }

    #[test]
    fn rejects_invalid_keys_envelopes_and_sizes() {
        let key = test_key();
        let cleartext = Secret::new("value");
        let envelope = Secret::new(encrypt(&key, "warehouse", "uri", "uri", &cleartext).unwrap());
        for invalid in [
            "".into(),
            "a".repeat(63),
            "ab".repeat(33),
            "g".repeat(64),
            "é".repeat(32),
        ] {
            let invalid = Secret::new(invalid);
            for err in [
                encrypt(&invalid, "warehouse", "uri", "uri", &cleartext).unwrap_err(),
                decrypt(&invalid, "warehouse", "uri", "uri", &envelope).unwrap_err(),
            ] {
                assert!(matches!(err, IglooError::Config(message) if message == INVALID_KEY));
            }
        }

        for invalid in [
            "raw value".into(),
            "igloo-aead:".into(),
            "igloo-aead:v1:".into(),
            "igloo-aead:v1:abcd".into(),
            format!("igloo-aead:v1:{}", "a".repeat(57)),
            format!("igloo-aead:v1:{}", "A".repeat(56)),
            format!("igloo-aead:v1:{}", "g".repeat(56)),
            format!("igloo-aead:v1:{}", "é".repeat(28)),
            format!(
                "igloo-aead:v1:{}",
                "ab".repeat(MAX_SECRET_BYTES + NONCE_LEN + CHACHA20_POLY1305.tag_len() + 1)
            ),
            envelope.expose().replacen(":v1:", ":v2:", 1),
        ] {
            assert!(matches!(
                decrypt(&key, "warehouse", "uri", "uri", &Secret::new(invalid)),
                Err(IglooError::Config(_))
            ));
        }

        let too_large = Secret::new("x".repeat(MAX_SECRET_BYTES + 1));
        assert!(matches!(
            encrypt(&key, "warehouse", "uri", "uri", &too_large),
            Err(IglooError::Config(_))
        ));
    }

    #[test]
    fn errors_redact_keys_cleartext_ciphertext_and_invalid_context() {
        let key = test_key();
        let invalid_key = Secret::new("key marker");
        let cleartext = Secret::new("cleartext marker");
        let envelope = Secret::new(encrypt(&key, "warehouse", "uri", "uri", &cleartext).unwrap());
        let bad_source = "source marker";
        let malformed = Secret::new("igloo-aead:version marker:body marker");
        let errors = [
            encrypt(&invalid_key, "warehouse", "uri", "uri", &cleartext).unwrap_err(),
            encrypt(&key, bad_source, "uri", "uri", &cleartext).unwrap_err(),
            decrypt(&key, "warehouse", "uri", "uri", &malformed).unwrap_err(),
            decrypt(&key, "other", "uri", "uri", &envelope).unwrap_err(),
        ];
        for err in errors {
            let diagnostic = format!("{err} {err:?}");
            for hidden in [
                key.expose(),
                invalid_key.expose(),
                cleartext.expose(),
                envelope.expose(),
                bad_source,
                "version marker",
                "body marker",
            ] {
                assert!(!diagnostic.contains(hidden));
            }
        }
    }
}
