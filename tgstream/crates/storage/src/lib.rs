//! SQLite 3.55.0 storage engine, AES-256-GCM crypto box, WAL shipper, and
//! catalog parity verifier for `tgstream` (RFC Module 8).

pub mod crypto_box;
pub mod db;
pub mod schema;
pub mod wal_shipper;

use thiserror::Error;

pub use crypto_box::{
    derive_key, open_aead, seal_aead, CryptoBox, DerivedKey, DOMAIN_BACKUP_AEAD,
    DOMAIN_SESSION_AEAD, DOMAIN_URL_HMAC, GCM_NONCE_LEN, GCM_TAG_LEN, KEY_LEN,
};
pub use db::{
    open_reader, AnimeEpisodeMapping, ApiToken, FileRef, MediaItem, ParityRow, StorageConfig,
    StorageEngine, UserActivity, WRITER_COALESCE_WINDOW,
};
pub use schema::{
    initialize_schema, FTS_VIRTUAL_TABLE, RELATIONAL_TABLES, SCHEMA_SQL,
};
pub use wal_shipper::{
    nightly_scrub_sql, open_and_verify_wal_batch, seal_wal_batch, WalBatchEnvelope,
    DEFAULT_ZSTD_LEVEL, WAL_ENVELOPE_VERSION,
};

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),

    #[error("crypto error: {0}")]
    Crypto(String),

    #[error("invalid key length: expected {expected} bytes, got {actual}")]
    InvalidKeyLength { expected: usize, actual: usize },

    #[error("invalid sealed payload: {0}")]
    InvalidSealedPayload(String),

    #[error("wal integrity verification failed: {0}")]
    WalIntegrity(String),

    #[error("writer actor channel closed")]
    WriterClosed,

    #[error("writer actor panicked")]
    WriterPanicked,

    #[error("channel receive error: {0}")]
    Channel(String),
}
