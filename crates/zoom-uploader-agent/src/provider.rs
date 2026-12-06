use std::sync::Arc;

use zoom_recording_core::destinations::{
    FileTransferConfig, FileTransferDestination, GoogleDriveConfig, GoogleDriveDestination,
    LocalFolderDestination, ObjectStoreProvider, OneDriveConfig, OneDriveDestination,
    TransferProtocol,
};
use zoom_recording_core::ledger::DestinationConfig;
use zoom_recording_core::{CoreError, DestinationProvider, Result};

use crate::credentials::resolve_secret_placeholders;

pub fn destination_provider(config: &DestinationConfig) -> Result<Arc<dyn DestinationProvider>> {
    let mut destination = config.clone();
    resolve_secret_placeholders(&mut destination.config)?;
    let kind = destination.kind.as_str();
    let unexpected = |expected: &str| {
        CoreError::InvalidInput(format!(
            "destination kind '{kind}' cannot build '{expected}'"
        ))
    };
    match kind {
        "local" => {
            let root = match serde_json::from_value::<LocalRoot>(destination.config.clone()) {
                Ok(root) => root.root,
                Err(_) => serde_json::from_value::<String>(destination.config.clone())
                    .map_err(|error| CoreError::InvalidInput(error.to_string()))?,
            };
            Ok(Arc::new(LocalFolderDestination::new(root)))
        }
        "s3" | "azure_blob" => {
            let provider_config: serde_json::Value =
                serde_json::from_value(destination.config.clone())
                    .map_err(|error| CoreError::InvalidInput(error.to_string()))?;
            let provider = if kind == "s3" {
                let settings = serde_json::from_value(provider_config)
                    .map_err(|error| CoreError::InvalidInput(error.to_string()))?;
                ObjectStoreProvider::s3(settings).map_err(destination_error)?
            } else {
                let settings = serde_json::from_value(provider_config)
                    .map_err(|error| CoreError::InvalidInput(error.to_string()))?;
                ObjectStoreProvider::azure_blob(settings).map_err(destination_error)?
            };
            Ok(Arc::new(provider))
        }
        "google_drive" => {
            let config: GoogleDriveConfig = serde_json::from_value(destination.config.clone())
                .map_err(|error| CoreError::InvalidInput(error.to_string()))?;
            Ok(Arc::new(GoogleDriveDestination::new(config)))
        }
        "onedrive" => {
            let config: OneDriveConfig = serde_json::from_value(destination.config.clone())
                .map_err(|error| CoreError::InvalidInput(error.to_string()))?;
            Ok(Arc::new(OneDriveDestination::new(config)))
        }
        "ftp" | "ftps" | "sftp" => {
            let mut config: FileTransferConfig = serde_json::from_value(destination.config.clone())
                .map_err(|error| CoreError::InvalidInput(error.to_string()))?;
            config.protocol = match kind {
                "ftp" => TransferProtocol::Ftp,
                "ftps" => TransferProtocol::Ftps,
                _ => TransferProtocol::Sftp,
            };
            Ok(Arc::new(FileTransferDestination::new(config)))
        }
        _ => Err(unexpected(kind)),
    }
}

fn destination_error(error: zoom_recording_core::destinations::DestinationFailure) -> CoreError {
    CoreError::Destination(error.to_string())
}

#[derive(Debug, Clone, serde::Deserialize)]
struct LocalRoot {
    root: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_local_destination_from_config() {
        let config = DestinationConfig {
            id: "test".into(),
            name: "Test".into(),
            kind: "local".into(),
            concurrency: 1,
            config: serde_json::json!({ "root": "/tmp/zoom-uploader-test" }),
        };
        let provider = destination_provider(&config).unwrap();
        assert_eq!(provider.name(), "local_folder");
    }

    #[test]
    fn rejects_unknown_destination_kind() {
        let config = DestinationConfig {
            id: "test".into(),
            name: "Test".into(),
            kind: "carrier_pigeon".into(),
            concurrency: 1,
            config: serde_json::json!({}),
        };
        assert!(destination_provider(&config).is_err());
    }
}
