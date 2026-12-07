//! Shared HTTP client policy for destination providers.
//!
//! Production HTTP clients use rustls, a bounded connection setup, and an idle
//! read timeout so a stalled service cannot leave an upload waiting forever.
//! Object-store providers receive the closest equivalent through their own
//! `ClientOptions`; see [`object_store_client_options`]. Those only offer a timeout for
//! the whole request, so it is sized from the largest body the request carries.

use std::time::Duration;

use reqwest::Client;

/// Connection establishment timeout for every HTTP-backed destination.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// Maximum idle time while waiting for response bytes from a destination.
pub const IDLE_READ_TIMEOUT: Duration = Duration::from_secs(60);

/// Slowest sustained throughput the whole-request timeout is sized for: 256 kbit/s.
/// A link slower than this cannot finish a multi-megabyte part before the timeout.
pub const MIN_THROUGHPUT_BYTES_PER_SECOND: u64 = 32_000;
/// Upper bound for the whole-request timeout, however large the request.
pub const MAX_REQUEST_TIMEOUT: Duration = Duration::from_secs(3 * 60 * 60);

/// Whole-request timeout for a request that moves up to `bytes`: the idle allowance plus
/// the time those bytes need at [`MIN_THROUGHPUT_BYTES_PER_SECOND`], capped at
/// [`MAX_REQUEST_TIMEOUT`].
pub fn request_timeout(bytes: u64) -> Duration {
    let transfer = Duration::from_secs(bytes.div_ceil(MIN_THROUGHPUT_BYTES_PER_SECOND));
    IDLE_READ_TIMEOUT
        .saturating_add(transfer)
        .min(MAX_REQUEST_TIMEOUT)
}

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
/// `object_store` exposes a whole-request timeout rather than a separate idle read
/// timeout. A fixed 60 seconds would make any part of several megabytes impossible on a slow
/// link, so the timeout grows with `max_request_bytes`, the largest body the client will
/// send or receive in one request (see [`request_timeout`]). The destination's configured
/// HTTP/HTTPS policy is preserved.
pub(crate) fn object_store_client_options(
    allow_http: bool,
    max_request_bytes: u64,
) -> object_store::ClientOptions {
    object_store::ClientOptions::new()
        .with_allow_http(allow_http)
        .with_connect_timeout(CONNECT_TIMEOUT)
        .with_timeout(request_timeout(max_request_bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;

    #[test]
    fn production_timeouts_are_bounded() {
        assert_eq!(CONNECT_TIMEOUT, Duration::from_secs(15));
        assert_eq!(IDLE_READ_TIMEOUT, Duration::from_secs(60));
        assert_eq!(MAX_REQUEST_TIMEOUT, Duration::from_secs(3 * 60 * 60));
        build_http_client().expect("production HTTP client should build");
    }

    #[test]
    fn request_timeout_scales_with_the_size_of_the_request() {
        const MIB: u64 = 1024 * 1024;
        // Nothing to move: just the idle allowance.
        assert_eq!(request_timeout(0), IDLE_READ_TIMEOUT);
        // The default 8 MiB part: 60 s plus 263 s at 256 kbit/s. The old fixed 60 s could
        // never finish it below ~1.1 Mbit/s.
        assert_eq!(request_timeout(8 * MIB), Duration::from_secs(60 + 263));
        // A larger chunk gets proportionally longer, and every size gets at least as long
        // as the time it needs at the minimum throughput.
        assert_eq!(request_timeout(64 * MIB), Duration::from_secs(60 + 2098));
        // The largest accepted part (256 MiB) needs 8389 s at the floor rate; the cap
        // leaves room for the idle allowance on top.
        assert_eq!(request_timeout(256 * MIB), Duration::from_secs(60 + 8389));
        for bytes in [MIB, 8 * MIB, 64 * MIB, 128 * MIB, 256 * MIB] {
            assert!(request_timeout(bytes).as_secs() >= bytes / MIN_THROUGHPUT_BYTES_PER_SECOND);
        }
        // Bounded however large the request is.
        assert_eq!(request_timeout(u64::MAX), MAX_REQUEST_TIMEOUT);
    }

    #[test]
    fn object_store_options_preserve_http_policy_and_size_the_timeout() {
        const MIB: u64 = 1024 * 1024;
        let timeout = |options: &object_store::ClientOptions| {
            options
                .get_config_value(&object_store::ClientConfigKey::Timeout)
                .unwrap()
        };
        let options = object_store_client_options(true, 8 * MIB);
        assert_eq!(
            options
                .get_config_value(&object_store::ClientConfigKey::ConnectTimeout)
                .as_deref(),
            Some("15s")
        );
        assert_eq!(timeout(&options), "5m 23s");
        assert_eq!(
            timeout(&object_store_client_options(true, 64 * MIB)),
            "35m 58s"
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
