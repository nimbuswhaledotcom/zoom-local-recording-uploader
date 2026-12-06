//! Shared HTTP client policy for destination providers.
//!
//! Production HTTP clients use rustls, a bounded connection setup, and an idle
//! read timeout so a stalled service cannot leave an upload waiting forever.
//! Object-store providers receive the closest equivalent through their own
//! `ClientOptions`; see [`object_store_client_options`].

use std::time::Duration;

use reqwest::Client;

/// Connection establishment timeout for every HTTP-backed destination.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// Maximum idle time while waiting for response bytes from a destination.
pub const IDLE_READ_TIMEOUT: Duration = Duration::from_secs(60);

/// Build the HTTP client used by direct `reqwest` destination providers.
pub fn build_http_client() -> reqwest::Result<Client> {
    build_http_client_with_timeouts(CONNECT_TIMEOUT, IDLE_READ_TIMEOUT)
}

/// Build a client with explicit timeouts for deterministic tests.
fn build_http_client_with_timeouts(
    connect_timeout: Duration,
    idle_read_timeout: Duration,
) -> reqwest::Result<Client> {
    Client::builder()
        .use_rustls_tls()
        .connect_timeout(connect_timeout)
        .read_timeout(idle_read_timeout)
        .build()
}

/// Apply the shared timeout policy to `object_store` clients.
///
/// `object_store` exposes a whole-request timeout rather than a separate idle
/// read timeout. We use the same 60-second bound there and preserve the
/// destination's configured HTTP/HTTPS policy.
pub(crate) fn object_store_client_options(allow_http: bool) -> object_store::ClientOptions {
    object_store::ClientOptions::new()
        .with_allow_http(allow_http)
        .with_connect_timeout(CONNECT_TIMEOUT)
        .with_timeout(IDLE_READ_TIMEOUT)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;

    #[test]
    fn production_timeouts_match_exporter_policy() {
        assert_eq!(CONNECT_TIMEOUT, Duration::from_secs(15));
        assert_eq!(IDLE_READ_TIMEOUT, Duration::from_secs(60));
        build_http_client().expect("production HTTP client should build");
    }

    #[test]
    fn object_store_options_preserve_http_policy_and_timeouts() {
        let options = object_store_client_options(true);
        assert_eq!(
            options
                .get_config_value(&object_store::ClientConfigKey::ConnectTimeout)
                .as_deref(),
            Some("15s")
        );
        assert_eq!(
            options
                .get_config_value(&object_store::ClientConfigKey::Timeout)
                .as_deref(),
            Some("1m")
        );
        assert_eq!(
            options
                .get_config_value(&object_store::ClientConfigKey::AllowHttp)
                .as_deref(),
            Some("true")
        );
    }

    #[tokio::test]
    async fn stalled_server_times_out_instead_of_hanging() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind test listener");
        let address = listener.local_addr().expect("read test listener address");
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept test connection");
            let mut request = [0_u8; 1024];
            let _ = stream.read(&mut request);
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n")
                .expect("write response headers");
            stream.flush().expect("flush response headers");
            thread::sleep(Duration::from_millis(500));
        });

        let client =
            build_http_client_with_timeouts(Duration::from_secs(1), Duration::from_millis(100))
                .expect("test HTTP client should build");
        let response = client
            .get(format!("http://{address}/"))
            .send()
            .await
            .expect("server should send response headers");
        let error = response
            .text()
            .await
            .expect_err("stalled response body should time out");
        assert!(error.is_timeout(), "expected timeout, got {error:?}");
        server.join().expect("test server should finish");
    }
}
