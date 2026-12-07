mod limit;
mod token;

pub use limit::{LoginAttempt, LoginLimiter};
pub use token::{issue_access_token, DEFAULT_TOKEN_TTL};

#[derive(Debug, thiserror::Error)]
pub enum AuthError {
    #[error("pgwire password must contain at least 16 characters and avoid common placeholders")]
    WeakPassword,
    #[error("Secure randomness is unavailable")]
    RandomUnavailable,
    #[error("Invalid access token lifetime")]
    InvalidTokenLifetime,
    #[error("Invalid access token record")]
    InvalidTokenRecord,
    #[error("Access token file operation failed")]
    TokenFile,
}

const PASSWORD_PLACEHOLDERS: [&str; 10] = [
    "password",
    "changeme",
    "placeholder",
    "yourpassword",
    "example",
    "secret",
    "1234567890",
    "qwerty",
    "letmein",
    "correcthorsebatterystaple",
];

pub fn validate_password(password: &str) -> Result<(), AuthError> {
    let count = password.chars().count();
    let normalized: String = password
        .chars()
        .filter(|character| character.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect();
    if count < 16
        || password.trim().is_empty()
        || PASSWORD_PLACEHOLDERS.iter().any(|p| normalized.contains(p))
        || password.chars().any(char::is_control)
    {
        return Err(AuthError::WeakPassword);
    }
    let chars: Vec<char> = password.chars().collect();
    if (1..=4).any(|period| {
        chars
            .iter()
            .enumerate()
            .all(|(i, c)| *c == chars[i % period])
    }) {
        return Err(AuthError::WeakPassword);
    }
    Ok(())
}

use igloo_query::agent::AgentError;
use std::io::Read;
use std::path::PathBuf;
use std::sync::Arc;
use subtle::ConstantTimeEq;
const TOKEN_MAX_BYTES: usize = 256;
const MIN_TOKEN_BYTES: usize = 32;
/// A team-wide bearer credential. Secret files are re-read per request so an
/// operator can revoke a token by atomically replacing or removing the file.
#[derive(Clone)]
pub enum HttpAuth {
    Environment(Arc<[u8]>),
    SecretFile(PathBuf),
    AccessTokenFile(PathBuf),
}

impl HttpAuth {
    pub fn from_environment() -> Result<Self, AgentError> {
        let token = match std::env::var("IGLOO_MCP_HTTP_TOKEN") {
            Ok(value) => Some(value),
            Err(std::env::VarError::NotPresent) => None,
            Err(_) => return Err(auth_setup_error()),
        };
        let path = std::env::var_os("IGLOO_MCP_HTTP_TOKEN_FILE").map(PathBuf::from);
        let access_path = std::env::var_os("IGLOO_ACCESS_TOKEN_FILE").map(PathBuf::from);
        match (token, path, access_path) {
            (Some(token), None, None) => {
                validate_token(token.as_bytes())?;
                Ok(Self::Environment(Arc::from(token.into_bytes())))
            }
            (None, Some(path), None) => {
                read_token_file(&path).map_err(|_| auth_setup_error())?;
                Ok(Self::SecretFile(path))
            }
            (None, None, Some(path)) => {
                token::validate_record(&path).map_err(|_| auth_setup_error())?;
                Ok(Self::AccessTokenFile(path))
            }
            (None, None, None) => Err(auth_setup_error()),
            _ => Err(AgentError::new(
                "invalid_configuration",
                "Configure only one HTTP MCP bearer token source.",
                "Set only one HTTP MCP token source.",
            )),
        }
    }

    pub fn verify_bearer(&self, header: &str) -> bool {
        let Some(presented) = parse_bearer(header) else {
            return false;
        };
        let expected = match self {
            Self::Environment(token) => token.to_vec(),
            Self::AccessTokenFile(path) => return token::verify(path, presented),
            Self::SecretFile(path) => match read_token_file(path) {
                Ok(token) => token,
                Err(_) => return false,
            },
        };
        constant_time_token_eq(&expected, presented)
    }
}

fn auth_setup_error() -> AgentError {
    AgentError::new(
        "authentication_configuration_error",
        "HTTP MCP requires a valid bearer token.",
        "Set IGLOO_ACCESS_TOKEN_FILE to a token digest file, or configure a legacy MCP token source.",
    )
}

fn read_token_file(path: &std::path::Path) -> Result<Vec<u8>, ()> {
    let file = std::fs::File::open(path).map_err(|_| ())?;
    let mut raw = Vec::with_capacity(TOKEN_MAX_BYTES + 2);
    file.take((TOKEN_MAX_BYTES + 3) as u64)
        .read_to_end(&mut raw)
        .map_err(|_| ())?;
    if raw.len() > TOKEN_MAX_BYTES + 2 {
        return Err(());
    }
    let mut token = raw.as_slice();
    if token.ends_with(b"\n") {
        token = &token[..token.len() - 1];
    }
    if token.ends_with(b"\r") {
        token = &token[..token.len() - 1];
    }
    validate_token(token).map_err(|_| ())?;
    Ok(token.to_vec())
}

fn validate_token(token: &[u8]) -> Result<(), AgentError> {
    if !(MIN_TOKEN_BYTES..=TOKEN_MAX_BYTES).contains(&token.len())
        || !token.iter().all(|b| (b'!'..=b'~').contains(b))
    {
        return Err(auth_setup_error());
    }
    Ok(())
}

/// Compare padded fixed-size buffers and include the length in the result.
/// The loop count is independent of either token's length or contents.
fn constant_time_token_eq(expected: &[u8], actual: &[u8]) -> bool {
    if expected.len() > TOKEN_MAX_BYTES || actual.len() > TOKEN_MAX_BYTES {
        return false;
    }
    let mut left = [0_u8; TOKEN_MAX_BYTES];
    let mut right = [0_u8; TOKEN_MAX_BYTES];
    left[..expected.len()].copy_from_slice(expected);
    right[..actual.len()].copy_from_slice(actual);
    bool::from(left.ct_eq(&right) & (expected.len() as u16).ct_eq(&(actual.len() as u16)))
}

fn parse_bearer(value: &str) -> Option<&[u8]> {
    let (scheme, token) = value.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("Bearer")
        || token.is_empty()
        || token.bytes().any(|b| b.is_ascii_whitespace())
    {
        return None;
    }
    Some(token.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn password_validation() {
        let unicode: String = ('一'..='丏').collect();
        let short: String = unicode.chars().take(15).collect();
        assert!(validate_password(&short).is_err());
        assert!(validate_password(&"ab".repeat(8)).is_err());
        assert!(validate_password(&" ".repeat(16)).is_err());
        for placeholder in PASSWORD_PLACEHOLDERS {
            let separated = placeholder
                .chars()
                .map(|c| c.to_ascii_uppercase().to_string())
                .collect::<Vec<_>>()
                .join("-");
            let candidate = format!("{unicode}-{separated}");
            assert!(validate_password(&candidate).is_err());
        }
        assert!(validate_password(&unicode).is_ok());
    }
}
