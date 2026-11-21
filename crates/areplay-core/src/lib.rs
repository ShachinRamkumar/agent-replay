//! SQLite bundles, content-addressed workspace snapshots, and trajectory comparisons.

pub mod diff;
pub mod snapshot;
pub mod store;

pub use diff::{diff_runs, diff_store_runs};
pub use snapshot::{SnapshotOptions, capture_workspace, diff_snapshots, restore_workspace};
pub use store::BundleStore;
