//! Core MTProto wire primitives, egress policy, pooling, and worker protocol
//! for the `tgstream` data plane.

pub mod crypto;
pub mod egress;
pub mod framing;
pub mod pool;
pub mod worker_proto;

pub use crypto::{
    aes256_expand_dec_keys, derive_aes_key_iv, ige_decrypt_inplace, verify_msg_key,
    AlignedChunkKey, CryptoError,
};
pub use egress::{
    open_lane_tcp_socket, LaneScorer, LaneStats, MARK_DIRECT, MARK_WARP, RESERVE_MEM_BYTES,
    SO_RESERVE_MEM,
};
pub use framing::{
    parse_decrypted_frame, shift_short_eof_to_aligned, FrameError, ParsedFrame, RpcErrorKind,
    MAX_GZIP_INFLATE_BYTES, SHORT_FILE_PAYLOAD_OFFSET, STANDARD_FILE_PAYLOAD_OFFSET,
};
pub use pool::{
    parse_multi_tokens_env, parse_multi_tokens_from_std_env, AimdWindow, BotLaneConfig,
    CooldownTracker, EgressLane, HeadroomTracker, PoolConfig,
};
pub use worker_proto::{
    compute_auth_mac, verify_auth_mac, ProtoError, WorkerOp, WorkerRequestHeader,
    WorkerResponseHeader, WorkerStatus, WORKER_PROTO_MAGIC, WORKER_PROTO_VERSION,
    WORKER_REQ_HEADER_LEN, WORKER_RESP_HEADER_LEN,
};
