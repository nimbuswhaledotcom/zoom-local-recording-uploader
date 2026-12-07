use zoom_recording_core::CoreError;

const SECRET_MARKER: &str = "$secret";

/// Every keychain entry this application reads or writes lives under this service name, so
/// a configuration file or UI request can never reach another application's credentials.
pub const KEYCHAIN_SERVICE: &str = "ZoomLocalUploader";

const MAX_ACCOUNT_CHARS: usize = 256;

/// Split `ZoomLocalUploader/<account>` into its parts, rejecting any other service.
fn parse_reference(reference: &str) -> Result<(&str, &str), CoreError> {
    let invalid = |why: &str| {
        CoreError::InvalidInput(format!(
            "secret reference must look like {KEYCHAIN_SERVICE}/<account>: {why}"
        ))
    };
    let (service, account) = reference
        .split_once('/')
        .ok_or_else(|| invalid("no account given"))?;
    if service != KEYCHAIN_SERVICE {
        return Err(invalid(
            "this application only uses its own keychain entries",
        ));
    }
    if account.is_empty() {
        return Err(invalid("the account is empty"));
    }
    if account.chars().count() > MAX_ACCOUNT_CHARS || account.chars().any(char::is_control) {
        return Err(invalid(
            "the account is too long or contains control characters",
        ));
    }
    Ok((service, account))
}

fn entry(reference: &str) -> Result<keyring::Entry, CoreError> {
    let (service, account) = parse_reference(reference)?;
    keyring::Entry::new(service, account)
        .map_err(|error| CoreError::InvalidInput(format!("unable to open keychain entry: {error}")))
}

pub fn store_secret(reference: &str, password: &str) -> Result<(), CoreError> {
    entry(reference)?
        .set_password(password)
        .map_err(|error| CoreError::InvalidInput(format!("unable to store secret: {error}")))
}

pub fn load_secret(reference: &str) -> Result<String, CoreError> {
    entry(reference)?
        .get_password()
        .map_err(|error| CoreError::InvalidInput(format!("unable to read secret: {error}")))
}

pub fn secret_exists(reference: &str) -> Result<bool, CoreError> {
    match entry(reference)?.get_password() {
        Ok(_) => Ok(true),
        Err(keyring::Error::NoEntry) => Ok(false),
        Err(error) => Err(CoreError::InvalidInput(format!(
            "unable to inspect secret: {error}"
        ))),
    }
}

pub fn delete_secret(reference: &str) -> Result<(), CoreError> {
    match entry(reference)?.delete_credential() {
        Ok(()) => Ok(()),
        Err(keyring::Error::NoEntry) => Ok(()),
        Err(error) => Err(CoreError::InvalidInput(format!(
            "unable to delete secret: {error}"
        ))),
    }
}

fn secret_reference(value: &serde_json::Value) -> Result<String, CoreError> {
    value
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| CoreError::InvalidInput("$secret must be a service/account string".into()))
}

pub fn resolve_secret_placeholders(value: &mut serde_json::Value) -> Result<(), CoreError> {
    match value {
        serde_json::Value::Object(object) => {
            if object.len() == 1 && object.contains_key(SECRET_MARKER) {
                let marker = object.get(SECRET_MARKER).cloned().unwrap_or_default();
                let reference = secret_reference(&marker)?;
                let password = load_secret(&reference)?;
                *value = serde_json::Value::String(password);
                return Ok(());
            }
            for (_, child) in object.iter_mut() {
                resolve_secret_placeholders(child)?;
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                resolve_secret_placeholders(item)?;
            }
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_this_applications_keychain_namespace_is_accepted() {
        for reference in [
            "ZoomLocalUploader/primary/s3/secret_access_key",
            "ZoomLocalUploader/a",
        ] {
            let (service, account) = parse_reference(reference).unwrap();
            assert_eq!(service, KEYCHAIN_SERVICE);
            assert_eq!(format!("{service}/{account}"), reference);
        }
        for reference in [
            "",
            "ZoomLocalUploader",
            "ZoomLocalUploader/",
            "login/anything",
            "Chrome Safe Storage/Chrome",
            "ZoomLocalUploaderEvil/x",
            "zoomlocaluploader/x",
            "/x",
            "ZoomLocalUploader/line\nbreak",
        ] {
            assert!(
                parse_reference(reference).is_err(),
                "{reference:?} must be rejected"
            );
        }
        let long = format!("{KEYCHAIN_SERVICE}/{}", "a".repeat(MAX_ACCOUNT_CHARS + 1));
        assert!(parse_reference(&long).is_err());
    }

    #[test]
    fn keychain_operations_refuse_foreign_entries_before_touching_the_keychain() {
        let foreign = "login/chrome";
        assert!(store_secret(foreign, "x").is_err());
        assert!(load_secret(foreign).is_err());
        assert!(secret_exists(foreign).is_err());
        assert!(delete_secret(foreign).is_err());
    }

    #[test]
    fn placeholders_outside_the_namespace_are_rejected_anywhere_in_a_config() {
        for config in [
            serde_json::json!({"password": {"$secret": "login/chrome"}}),
            serde_json::json!({"a": [{"b": {"$secret": "Other/x"}}]}),
            serde_json::json!({"password": {"$secret": 5}}),
        ] {
            let mut value = config.clone();
            let error = resolve_secret_placeholders(&mut value).unwrap_err();
            assert!(
                matches!(error, CoreError::InvalidInput(_)),
                "{config}: {error:?}"
            );
            assert_eq!(value, config, "nothing is substituted on failure");
        }
        // Configurations without references pass through untouched.
        let mut plain = serde_json::json!({"bucket": "b", "list": [1, 2]});
        resolve_secret_placeholders(&mut plain).unwrap();
        assert_eq!(plain, serde_json::json!({"bucket": "b", "list": [1, 2]}));
    }
}
