//! Reusable engine for discovering local Zoom recordings and uploading them to
//! customer-controlled destinations.
//!
//! The crate intentionally has no application settings, keychain, or UI dependencies.
//! Callers provide configuration and destination implementations; the ledger remains the
//! durable source of truth.

pub mod destinations;
pub mod discovery;
pub mod error;
pub mod integrity;
pub mod ledger;
pub mod lock;
pub mod manifest;
pub mod model;
pub mod queue;
pub mod redact;

#[cfg(test)]
pub(crate) mod testing;

pub use destinations::{DestinationProvider, DestinationResult};
pub use discovery::{discover_recordings, DiscoveryConfig};
pub use error::{CoreError, Result};
pub use model::{AssetKind, MeetingRecord, RecordingAsset, UploadJob, UploadJobStatus};
pub use queue::RunReport;
