//! Transport and SCRAM authentication for the PostgreSQL listener.

use std::fmt;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::Sink;
use igloo_auth::{validate_password, LoginAttempt, LoginLimiter};
use igloo_query::errors::{IglooError, Result};
use pgwire::api::auth::sasl::scram::{gen_salted_password, ScramAuth, SCRAM_ITERATIONS};
use pgwire::api::auth::sasl::SASLAuthStartupHandler;
use pgwire::api::auth::{
    AuthSource, DefaultServerParameterProvider, LoginInfo, Password, StartupHandler,
};
use pgwire::api::{ClientInfo, PgWireConnectionState, METADATA_USER};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage};
use pgwire::tokio::TlsAcceptor;
use ring::hmac;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::sync::Mutex;

const FAILURE_DELAY: Duration = Duration::from_millis(500);
const USER_MAX_BYTES: usize = 63;
const SALT_BYTES: usize = 16;

#[derive(Clone)]
pub struct TlsIdentity {
    certificate_pem: Arc<[u8]>,
    acceptor: TlsAcceptor,
}

impl TlsIdentity {
    /// Load an ordered PEM certificate chain and its PEM private key.
    pub fn from_pem(certificates: &[u8], key: &[u8]) -> Result<Self> {
        let chain = CertificateDer::pem_slice_iter(certificates)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| config_error("invalid pgwire TLS certificate chain"))?;
        let key = PrivateKeyDer::from_pem_slice(key)
            .map_err(|_| config_error("invalid pgwire TLS private key"))?;
        let builder = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|_| config_error("cannot configure pgwire TLS protocol versions"))?;
        let mut server = builder
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .map_err(|_| config_error("invalid pgwire TLS certificate and key pair"))?;
        // PostgreSQL's direct TLS handshake negotiates this ALPN protocol.
        // Traditional SSLRequest clients may leave ALPN unset.
        server.alpn_protocols = vec![b"postgresql".to_vec()];
        Ok(Self {
            certificate_pem: Arc::from(certificates),
            acceptor: TlsAcceptor::from(Arc::new(server)),
        })
    }
}

#[derive(Clone)]
pub struct PgWireSecurity {
    passwords: Arc<PasswordSource>,
    limiter: Arc<LoginLimiter>,
    tls: Option<TlsIdentity>,
}

impl PgWireSecurity {
    /// Construct settings without process environment dependencies.
    pub fn new(user: &str, password: &str, tls: Option<TlsIdentity>) -> Result<Self> {
        if user.is_empty() || user.len() > USER_MAX_BYTES || user.chars().any(char::is_control) {
            return Err(config_error("invalid pgwire administrator username"));
        }
        validate_password(password).map_err(|error| config_error(error.to_string()))?;
        let mut salt = [0; SALT_BYTES];
        let mut dummy_key = [0; 32];
        getrandom::fill(&mut salt)
            .and_then(|()| getrandom::fill(&mut dummy_key))
            .map_err(|_| config_error("OS randomness unavailable for pgwire authentication"))?;
        let security = Self {
            passwords: Arc::new(PasswordSource {
                user: user.to_owned(),
                password: Password::new(
                    Some(salt.to_vec()),
                    gen_salted_password(password, &salt, SCRAM_ITERATIONS),
                ),
                dummy_key: hmac::Key::new(hmac::HMAC_SHA256, &dummy_key),
            }),
            limiter: Arc::new(LoginLimiter::default()),
            tls,
        };
        security
            .scram()
            .map_err(|_| config_error("invalid pgwire TLS channel-binding certificate"))?;
        Ok(security)
    }

    /// Load the administrator login and optional TLS identity for `igloo serve`.
    pub fn from_environment() -> Result<Self> {
        let user = match std::env::var("IGLOO_ADMIN_USER") {
            Ok(user) => user,
            Err(std::env::VarError::NotPresent) => "igloo".to_owned(),
            Err(_) => return Err(config_error("IGLOO_ADMIN_USER must be valid UTF-8")),
        };
        let password = std::env::var("IGLOO_ADMIN_PASSWORD")
            .map_err(|_| config_error("set IGLOO_ADMIN_PASSWORD to start pgwire"))?;
        let cert = std::env::var_os("IGLOO_TLS_CERT_FILE");
        let key = std::env::var_os("IGLOO_TLS_KEY_FILE");
        let tls = match (cert, key) {
            (Some(cert), Some(key)) => {
                let certificates = std::fs::read(cert)
                    .map_err(|_| config_error("could not read IGLOO_TLS_CERT_FILE"))?;
                let key = std::fs::read(key)
                    .map_err(|_| config_error("could not read IGLOO_TLS_KEY_FILE"))?;
                Some(TlsIdentity::from_pem(&certificates, &key)?)
            }
            (None, None) => None,
            _ => {
                return Err(config_error(
                    "set both IGLOO_TLS_CERT_FILE and IGLOO_TLS_KEY_FILE",
                ))
            }
        };
        Self::new(&user, &password, tls)
    }

    pub fn validate_listener(&self, addr: SocketAddr) -> Result<()> {
        if self.tls.is_none() && !addr.ip().to_canonical().is_loopback() {
            return Err(config_error(
                "pgwire requires TLS on a non-loopback listener",
            ));
        }
        Ok(())
    }

    pub(crate) fn tls_acceptor(&self) -> Option<TlsAcceptor> {
        self.tls.as_ref().map(|identity| identity.acceptor.clone())
    }

    fn scram(&self) -> PgWireResult<ScramAuth> {
        let mut scram = ScramAuth::new(self.passwords.clone());
        if let Some(tls) = &self.tls {
            scram.configure_certificate(&tls.certificate_pem)?;
        }
        Ok(scram)
    }

    pub(crate) fn startup(&self) -> PgWireResult<SecureStartup> {
        Ok(SecureStartup {
            handler: SASLAuthStartupHandler::new(Arc::new(
                DefaultServerParameterProvider::default(),
            ))
            .with_scram(self.scram()?),
            limiter: self.limiter.clone(),
            require_tls: self.tls.is_some(),
            attempt: Mutex::new(None),
            authenticated: AtomicBool::new(false),
        })
    }
}

fn config_error(message: impl Into<String>) -> IglooError {
    IglooError::Config(message.into())
}

struct PasswordSource {
    user: String,
    password: Password,
    dummy_key: hmac::Key,
}

impl fmt::Debug for PasswordSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PasswordSource { *** }")
    }
}

#[async_trait]
impl AuthSource for PasswordSource {
    async fn get_password(&self, login: &LoginInfo) -> PgWireResult<Password> {
        let user = login.user().unwrap_or_default();
        // A stable, per-login dummy salt lets unknown users complete the same
        // SCRAM exchange with generic failures.
        let salt = hmac::sign(&self.dummy_key, user.as_bytes());
        let dummy = hmac::sign(&self.dummy_key, salt.as_ref());
        if user == self.user {
            Ok(self.password.clone())
        } else {
            Ok(Password::new(
                Some(salt.as_ref()[..SALT_BYTES].to_vec()),
                dummy.as_ref().to_vec(),
            ))
        }
    }
}

pub(crate) struct SecureStartup {
    handler: SASLAuthStartupHandler<DefaultServerParameterProvider>,
    limiter: Arc<LoginLimiter>,
    require_tls: bool,
    attempt: Mutex<Option<LoginAttempt>>,
    authenticated: AtomicBool,
}

impl SecureStartup {
    pub(crate) fn require_authenticated(&self) -> PgWireResult<()> {
        // The pgwire connection state is a protocol state. Only a successful
        // SCRAM exchange marks this socket as authorized to execute a query.
        if self.authenticated.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(fatal("28000", "pgwire authentication is required"))
        }
    }
}

#[async_trait]
impl StartupHandler for SecureStartup {
    async fn on_startup<C>(
        &self,
        client: &mut C,
        message: PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: fmt::Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let peer = client.socket_addr().ip().to_canonical();
        if !client.is_secure() && (self.require_tls || !peer.is_loopback()) {
            return Err(fatal("28000", "TLS is required for this pgwire connection"));
        }

        let mut attempt = self.attempt.lock().await;
        match &message {
            PgWireFrontendMessage::Startup(startup) if attempt.is_none() => {
                let user = startup
                    .parameters
                    .get(METADATA_USER)
                    .filter(|user| user.len() <= USER_MAX_BYTES)
                    .map_or("", String::as_str);
                *attempt = self.limiter.begin(user, peer);
                if attempt.is_none() {
                    return Err(auth_failure().await);
                }
            }
            PgWireFrontendMessage::PasswordMessageFamily(_) if attempt.is_some() => {}
            _ => {
                drop(attempt.take());
                return Err(auth_failure().await);
            }
        }

        if self.handler.on_startup(client, message).await.is_err() {
            drop(attempt.take());
            return Err(auth_failure().await);
        }
        if matches!(client.state(), PgWireConnectionState::ReadyForQuery) {
            let Some(attempt) = attempt.take() else {
                return Err(auth_failure().await);
            };
            attempt.succeed();
            self.authenticated.store(true, Ordering::Release);
        }
        Ok(())
    }
}

async fn auth_failure() -> PgWireError {
    tokio::time::sleep(FAILURE_DELAY).await;
    fatal("28P01", "password authentication failed")
}

fn fatal(code: &str, message: &str) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "FATAL".to_owned(),
        code.to_owned(),
        message.to_owned(),
    )))
}
