pub mod auth;
pub mod backend;
pub mod formatter;
pub mod iptv;
pub mod nfo;
pub mod routes;
pub mod subtitles;
pub mod telemetry;
pub mod url_codec;

pub use auth::{AuthConfig, AuthError, SignedLinkParams};
pub use backend::{
    BackendError, BoxFuture, ByteRange, ByteStream, ChannelByteStream, DiskCacheBackend,
    StreamBackend, StreamFileMeta, StreamOpenResult,
};
pub use formatter::{FormatError, PresetName, StreamContext, MAX_FUEL, MAX_LEN};
pub use iptv::{normalize_batch, normalize_iter, NormalizedIptvChannel, RawIptvChannel};
pub use nfo::{emit_episode_nfo, emit_movie_nfo, emit_tvshow_nfo, EpisodeNfo, MovieNfo, TvShowNfo};
pub use routes::{
    build_router, parse_range_header, parse_range_spec, resolve_range, AppState, RangeSpec,
    MAX_DIRECT_RANGE_BYTES, NUVIO_BUCKETS, X_ACCEL_CACHE_PREFIX,
};
pub use subtitles::{normalize_to_webvtt, SubtitleFormat};
pub use telemetry::{
    redact_secrets, FlightRecorder, Metrics, FLIGHT_RECORDER_CAPACITY_BYTES, METRICS,
};
pub use url_codec::{
    base62_decode, base62_encode, decode_json, decode_stream_ref, encode_json, encode_stream_ref,
    normalize_chat_id, strip_chat_id_prefix, StreamRef, UrlCodecError, BASE62_ALPHABET,
};
