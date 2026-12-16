use crate::AuthError;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::{Read, Write};
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use subtle::ConstantTimeEq;

pub const DEFAULT_TOKEN_TTL: Duration = Duration::from_secs(90 * 24 * 60 * 60);
const MAX_RECORD_BYTES: u64 = 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TokenRecord {
    digest: String,
    expires_at: u64,
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

pub fn issue_access_token(path: &Path, ttl: Duration) -> Result<String, AuthError> {
    if ttl.is_zero() || ttl > DEFAULT_TOKEN_TTL {
        return Err(AuthError::InvalidTokenLifetime);
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| AuthError::InvalidTokenLifetime)?;
    let expiry = now
        .checked_add(ttl)
        .ok_or(AuthError::InvalidTokenLifetime)?
        .as_secs();
    if expiry <= now.as_secs() {
        return Err(AuthError::InvalidTokenLifetime);
    }
    let mut random = [0u8; 32];
    getrandom::fill(&mut random).map_err(|_| AuthError::RandomUnavailable)?;
    let token = format!("igloo_{}", hex(&random));
    let record = TokenRecord {
        digest: hex(&Sha256::digest(token.as_bytes())),
        expires_at: expiry,
    };
    let bytes = serde_json::to_vec(&record).map_err(|_| AuthError::InvalidTokenRecord)?;
    // A temporary file in the destination directory permits an atomic, no-clobber hard link.
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut temp_random = [0u8; 16];
    getrandom::fill(&mut temp_random).map_err(|_| AuthError::RandomUnavailable)?;
    let temp = parent.join(format!(".igloo-token-{}", hex(&temp_random)));
    let mut created = false;
    let result = (|| {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temp).map_err(|_| AuthError::TokenFile)?;
        created = true;
        file.write_all(&bytes).map_err(|_| AuthError::TokenFile)?;
        file.sync_all().map_err(|_| AuthError::TokenFile)?;
        std::fs::hard_link(&temp, path).map_err(|_| AuthError::TokenFile)?;
        Ok(())
    })();
    if created {
        let _ = std::fs::remove_file(&temp);
    }
    result?;
    Ok(token)
}

fn read_record(path: &Path) -> Result<TokenRecord, AuthError> {
    let file = std::fs::File::open(path).map_err(|_| AuthError::TokenFile)?;
    let mut bytes = Vec::new();
    file.take(MAX_RECORD_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| AuthError::TokenFile)?;
    if bytes.len() as u64 > MAX_RECORD_BYTES {
        return Err(AuthError::InvalidTokenRecord);
    }
    let record: TokenRecord =
        serde_json::from_slice(&bytes).map_err(|_| AuthError::InvalidTokenRecord)?;
    if record.digest.len() != 64
        || !record
            .digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(AuthError::InvalidTokenRecord);
    }
    Ok(record)
}

pub(crate) fn validate_record(path: &Path) -> Result<(), AuthError> {
    read_record(path).map(|_| ())
}

pub(crate) fn verify(path: &Path, token: &[u8]) -> bool {
    if token.len() != 70
        || !token.starts_with(b"igloo_")
        || !token[6..]
            .iter()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b))
    {
        return false;
    }
    let Ok(record) = read_record(path) else {
        return false;
    };
    let Ok(now) = SystemTime::now().duration_since(UNIX_EPOCH) else {
        return false;
    };
    if now.as_secs() >= record.expires_at {
        return false;
    }
    let mut expected = [0u8; 32];
    let (pairs, _) = record.digest.as_bytes().as_chunks::<2>();
    for (i, pair) in pairs.iter().enumerate() {
        let nibble = |b: u8| if b <= b'9' { b - b'0' } else { b - b'a' + 10 };
        expected[i] = (nibble(pair[0]) << 4) | nibble(pair[1]);
    }
    let actual = Sha256::digest(token);
    bool::from(actual.as_slice().ct_eq(&expected))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn token_lifecycle() {
        let mut random = [0; 16];
        getrandom::fill(&mut random).unwrap();
        let path = std::env::temp_dir().join(format!("igloo-test-{}", hex(&random)));
        let token = issue_access_token(&path, DEFAULT_TOKEN_TTL).unwrap();
        assert_eq!(token.len(), 70);
        assert!(token.starts_with("igloo_"));
        let contents = std::fs::read_to_string(&path).unwrap();
        assert!(!contents.contains(&token));
        assert!(issue_access_token(&path, DEFAULT_TOKEN_TTL).is_err());
        assert!(verify(&path, token.as_bytes()));
        let mut wrong = token.as_bytes().to_vec();
        wrong[6] = if wrong[6] == b'0' { b'1' } else { b'0' };
        assert!(!verify(&path, &wrong));
        let record = TokenRecord {
            digest: hex(&Sha256::digest(token.as_bytes())),
            expires_at: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        };
        std::fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
        assert!(!verify(&path, token.as_bytes()));
        std::fs::remove_file(&path).unwrap();
        assert!(!verify(&path, token.as_bytes()));
    }
}
