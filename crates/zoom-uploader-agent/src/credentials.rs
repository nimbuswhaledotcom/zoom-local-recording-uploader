use zoom_recording_core::CoreError;

const SECRET_MARKER: &str = "$secret";

fn entry(reference: &str) -> Result<keyring::Entry, CoreError> {
    let (service, account) = reference.split_once('/').ok_or_else(|| {
        CoreError::InvalidInput("secret reference must be service/account".into())
    })?;
    if service.is_empty() || account.is_empty() {
        return Err(CoreError::InvalidInput(
            "secret service and account must not be empty".into(),
        ));
    }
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
