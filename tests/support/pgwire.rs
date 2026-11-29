use igloo::server::PgWireSecurity;
use std::net::SocketAddr;
use std::sync::LazyLock;
use uuid::Uuid;

pub const USER: &str = "igloo";

pub fn password() -> &'static str {
    static PASSWORD: LazyLock<String> = LazyLock::new(|| Uuid::new_v4().to_string());
    &PASSWORD
}

pub fn security() -> PgWireSecurity {
    PgWireSecurity::new(USER, password(), None).expect("test SCRAM settings")
}

pub fn connection_string(address: SocketAddr) -> String {
    format!(
        "host={} port={} user={USER} password={}",
        address.ip(),
        address.port(),
        password()
    )
}
