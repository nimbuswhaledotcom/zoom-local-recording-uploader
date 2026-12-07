//! Keeping secrets out of the ledger, logs, and error text.

use regex::Regex;
use serde_json::Value;
use std::sync::OnceLock;

/// Placeholder written in place of a secret value.
pub const REDACTED: &str = "<redacted>";

/// Longest error message kept in the ledger; server error bodies can be arbitrarily large.
pub const MAX_MESSAGE_CHARS: usize = 500;

fn is_reference(object: &serde_json::Map<String, Value>) -> bool {
    object.len() == 1 && object.contains_key("$secret")
}

/// Whether a configuration field holds a secret, judged by its name.
fn is_secret_key(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    matches!(name.as_str(), "access_key" | "private_key_pem")
        || ["secret", "token", "password", "passphrase", "credential"]
            .iter()
            .any(|word| name.contains(word))
}

/// Copy a destination configuration with every secret value replaced by a placeholder.
///
/// `{"$secret": "..."}` keychain references are kept: they name a secret but are not one,
/// and the ledger needs them to describe where credentials come from.
pub fn redact_config(value: &Value) -> Value {
    match value {
        Value::Object(object) if is_reference(object) => value.clone(),
        Value::Object(object) => Value::Object(
            object
                .iter()
                .map(|(key, child)| {
                    let hidden = is_secret_key(key)
                        && !matches!(child, Value::Null)
                        && !matches!(child, Value::Object(o) if is_reference(o));
                    let child = if hidden {
                        Value::String(REDACTED.to_owned())
                    } else {
                        redact_config(child)
                    };
                    (key.clone(), child)
                })
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(redact_config).collect()),
        // A PEM block is a private key whatever the field is called.
        Value::String(text) if text.contains("-----BEGIN") => Value::String(REDACTED.to_owned()),
        other => other.clone(),
    }
}

struct Patterns {
    url: Regex,
    bearer: Regex,
    json_secret: Regex,
    assignment: Regex,
}

fn patterns() -> &'static Patterns {
    static PATTERNS: OnceLock<Patterns> = OnceLock::new();
    PATTERNS.get_or_init(|| {
        const WORDS: &str = "access_token|refresh_token|id_token|client_secret|secret_access_key|session_token|password|passphrase|secret|signature|sig|token|api_?key|authorization";
        Patterns {
            // scheme://[userinfo@]host/path[?query]  ->  scheme://host/path
            url: Regex::new(r"(?i)\b([a-z][a-z0-9+.\-]*://)(?:[^\s/@]+@)?([^\s?#]*)(?:[?#]\S*)?")
                .expect("url pattern"),
            bearer: Regex::new(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=\-]+").expect("bearer pattern"),
            json_secret: Regex::new(&format!(r#"(?i)("(?:{WORDS})"\s*:\s*)"[^"]*""#)).expect("json pattern"),
            assignment: Regex::new(&format!(r#"(?i)\b({WORDS})(\s*[=:]\s*)[^\s&;,"']+"#))
                .expect("assignment pattern"),
        }
    })
}

/// Make an error message safe to store and show: drop URL query strings and credentials
/// (signed URLs carry tokens and signatures there), mask bearer tokens and common
/// `key=value` / JSON secrets, and cap the length.
pub fn sanitize_message(message: &str) -> String {
    let patterns = patterns();
    let text = patterns.url.replace_all(message, "$1$2");
    let text = patterns.bearer.replace_all(&text, "$1 <redacted>");
    let text = patterns
        .json_secret
        .replace_all(&text, "${1}\"<redacted>\"");
    let text = patterns.assignment.replace_all(&text, "${1}${2}<redacted>");
    let mut text = text.into_owned();
    if text.chars().count() > MAX_MESSAGE_CHARS {
        text = text.chars().take(MAX_MESSAGE_CHARS).collect::<String>() + "…";
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn config_secrets_are_replaced_but_routing_fields_and_references_stay() {
        let config = json!({
            "bucket": "recordings",
            "access_key_id": "AKIDVISIBLE",
            "secret_access_key": "plain-secret",
            "session_token": "plain-token",
            "access_key": "azure-key",
            "client_secret": "oauth-secret",
            "refresh_token": {"$secret": "ZoomLocalUploader/primary/refresh"},
            "password": "pw",
            "passphrase": null,
            "private_key": "/home/me/.ssh/id_ed25519",
            "nested": {"api_password": "deep", "keep": 1},
            "list": [{"token": "t"}, "-----BEGIN PRIVATE KEY-----\nabc"],
        });
        let redacted = redact_config(&config);
        assert_eq!(redacted["bucket"], "recordings");
        assert_eq!(redacted["access_key_id"], "AKIDVISIBLE");
        assert_eq!(
            redacted["private_key"], "/home/me/.ssh/id_ed25519",
            "a key path is not a secret"
        );
        assert_eq!(
            redacted["refresh_token"],
            json!({"$secret": "ZoomLocalUploader/primary/refresh"})
        );
        assert_eq!(redacted["passphrase"], Value::Null);
        for hidden in [
            &redacted["secret_access_key"],
            &redacted["session_token"],
            &redacted["access_key"],
            &redacted["client_secret"],
            &redacted["password"],
            &redacted["nested"]["api_password"],
            &redacted["list"][0]["token"],
            &redacted["list"][1],
        ] {
            assert_eq!(hidden, REDACTED);
        }
        assert_eq!(redacted["nested"]["keep"], 1);
        let flat = redacted.to_string();
        for leaked in [
            "plain-secret",
            "plain-token",
            "azure-key",
            "oauth-secret",
            "deep",
            "BEGIN PRIVATE",
        ] {
            assert!(!flat.contains(leaked), "{leaked} leaked: {flat}");
        }
    }

    #[test]
    fn messages_lose_signed_urls_credentials_and_tokens() {
        let message = concat!(
            "GET https://bucket.s3.amazonaws.com/a/b.mp4?X-Amz-Signature=deadbeef&X-Amz-Credential=AKID failed; ",
            "retry https://user:hunter2@ftp.example.com/path?token=abc#frag; ",
            "Authorization: Bearer ya29.a0AfH6SMB-token ",
            "body {\"error\":\"bad\",\"refresh_token\":\"1//0gSECRET\",\"client_secret\": \"cs\"} ",
            "password=hunter2&access_token=zzz sig=abc123"
        );
        let clean = sanitize_message(message);
        for leaked in [
            "deadbeef",
            "AKID",
            "hunter2",
            "abc#frag",
            "ya29",
            "1//0gSECRET",
            "\"cs\"",
            "zzz",
            "abc123",
            "frag",
        ] {
            assert!(!clean.contains(leaked), "{leaked} leaked: {clean}");
        }
        // The useful parts survive: host, path, and what went wrong.
        assert!(
            clean.contains("https://bucket.s3.amazonaws.com/a/b.mp4"),
            "{clean}"
        );
        assert!(clean.contains("ftp.example.com/path"), "{clean}");
        assert!(
            clean.contains("failed") && clean.contains("\"error\":\"bad\""),
            "{clean}"
        );
    }

    #[test]
    fn long_messages_are_capped() {
        let clean = sanitize_message(&"x".repeat(5000));
        assert_eq!(clean.chars().count(), MAX_MESSAGE_CHARS + 1);
        assert!(clean.ends_with('…'));
        assert_eq!(sanitize_message("short and plain"), "short and plain");
    }
}
