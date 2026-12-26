//! MTProto TCP transport codecs (`TcpAbridged`, `TcpIntermediate`), quick-ack /
//! negative transport error decoding, production DC table, and lane-aware
//! async TCP + optional SOCKS5 connect helpers.

use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};

use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::egress::open_lane_tcp_socket;
use crate::pool::EgressLane;

/// Standard MTProto TCP port across Telegram production DCs.
pub const MTPROTO_PORT: u16 = 443;

/// Single-byte init header for the MTProto abridged transport.
pub const ABRIDGED_INIT: u8 = 0xef;

/// Four-byte init header for the MTProto intermediate transport.
pub const INTERMEDIATE_INIT: [u8; 4] = [0xee, 0xee, 0xee, 0xee];

/// Hard upper bound on a single MTProto transport frame (16 MiB).
/// Prevents malformed length prefixes from exhausting memory on constrained hosts.
pub const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;

/// Production Telegram DC endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DcEndpoint {
    pub dc_id: u8,
    pub addr: SocketAddr,
}

/// Telegram production DC1..DC5 IPv4 endpoints on TCP port 443.
pub const PRODUCTION_DCS: [DcEndpoint; 5] = [
    DcEndpoint {
        dc_id: 1,
        addr: SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(149, 154, 175, 53), MTPROTO_PORT)),
    },
    DcEndpoint {
        dc_id: 2,
        addr: SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(149, 154, 167, 51), MTPROTO_PORT)),
    },
    DcEndpoint {
        dc_id: 3,
        addr: SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(149, 154, 175, 100), MTPROTO_PORT)),
    },
    DcEndpoint {
        dc_id: 4,
        addr: SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(149, 154, 167, 91), MTPROTO_PORT)),
    },
    DcEndpoint {
        dc_id: 5,
        addr: SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(91, 108, 56, 130), MTPROTO_PORT)),
    },
];

/// Look up the standard IPv4 MTProto endpoint for a production DC (1..=5).
#[inline]
pub const fn production_dc_addr(dc_id: u8) -> Option<SocketAddr> {
    match dc_id {
        1 => Some(PRODUCTION_DCS[0].addr),
        2 => Some(PRODUCTION_DCS[1].addr),
        3 => Some(PRODUCTION_DCS[2].addr),
        4 => Some(PRODUCTION_DCS[3].addr),
        5 => Some(PRODUCTION_DCS[4].addr),
        _ => None,
    }
}

/// Human-readable description for Telegram 4-byte negative transport errors.
pub const fn transport_error_description(code: i32) -> &'static str {
    match code {
        -404 => "auth key not found",
        -429 => "transport flood",
        -444 => "invalid dc",
        _ => "unknown transport error",
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum TransportError {
    #[error("payload must be non-empty")]
    EmptyPayload,
    #[error("payload length {0} is not a multiple of 4 bytes")]
    UnalignedPayload(usize),
    #[error("frame length {0} exceeds maximum allowed {MAX_FRAME_LEN} bytes")]
    PayloadTooLarge(usize),
    #[error("unexpected EOF while reading transport frame")]
    UnexpectedEof,
    #[error("invalid Telegram production DC id {0} (expected 1..=5)")]
    InvalidDc(u8),
    #[error("MTProto transport error {0}")]
    TransportCode(i32),
    #[error("SOCKS5 handshake failed: {0}")]
    Socks5(String),
    #[error("transport I/O error: {0}")]
    Io(String),
}

impl From<std::io::Error> for TransportError {
    fn from(err: std::io::Error) -> Self {
        if err.kind() == std::io::ErrorKind::UnexpectedEof {
            Self::UnexpectedEof
        } else {
            Self::Io(err.to_string())
        }
    }
}

/// Decoded MTProto transport-level frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransportFrame {
    /// Standard MTProto payload bytes (always 4-byte aligned).
    Data(Vec<u8>),
    /// 4-byte quick-ack token (high bit set on the wire).
    QuickAck(u32),
    /// 4-byte negative transport error code (e.g., `-404`, `-429`, `-444`).
    Error(i32),
}

/// Selected MTProto TCP transport framing mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportCodec {
    Abridged,
    Intermediate,
}

impl TransportCodec {
    pub async fn write_init<W: AsyncWrite + Unpin>(
        self,
        writer: &mut W,
    ) -> Result<(), TransportError> {
        match self {
            Self::Abridged => TcpAbridged::write_init(writer).await,
            Self::Intermediate => TcpIntermediate::write_init(writer).await,
        }
    }

    pub async fn write_frame<W: AsyncWrite + Unpin>(
        self,
        writer: &mut W,
        payload: &[u8],
    ) -> Result<(), TransportError> {
        match self {
            Self::Abridged => TcpAbridged::write_frame(writer, payload).await,
            Self::Intermediate => TcpIntermediate::write_frame(writer, payload).await,
        }
    }

    pub async fn read_frame<R: AsyncRead + Unpin>(
        self,
        reader: &mut R,
    ) -> Result<TransportFrame, TransportError> {
        match self {
            Self::Abridged => TcpAbridged::read_frame(reader).await,
            Self::Intermediate => TcpIntermediate::read_frame(reader).await,
        }
    }
}

fn validate_outgoing_payload(payload: &[u8]) -> Result<(), TransportError> {
    if payload.is_empty() {
        return Err(TransportError::EmptyPayload);
    }
    if payload.len() % 4 != 0 {
        return Err(TransportError::UnalignedPayload(payload.len()));
    }
    if payload.len() > MAX_FRAME_LEN {
        return Err(TransportError::PayloadTooLarge(payload.len()));
    }
    Ok(())
}

fn classify_4byte_payload(bytes: [u8; 4]) -> TransportFrame {
    let signed = i32::from_le_bytes(bytes);
    if signed < 0 {
        TransportFrame::Error(signed)
    } else {
        TransportFrame::Data(bytes.to_vec())
    }
}

/// MTProto TCP Abridged codec (`0xef` init, 1-byte `< 0x7f` or 4-byte `0x7f` word-length prefix).
pub struct TcpAbridged;

impl TcpAbridged {
    /// Encode a payload into an abridged frame (without the one-time `0xef` init byte).
    pub fn encode_frame(payload: &[u8]) -> Result<Vec<u8>, TransportError> {
        validate_outgoing_payload(payload)?;
        let words = payload.len() / 4;
        if words > 0x00ff_ffff {
            return Err(TransportError::PayloadTooLarge(payload.len()));
        }

        let header_len = if words < 0x7f { 1 } else { 4 };
        let mut out = Vec::with_capacity(header_len + payload.len());
        if words < 0x7f {
            out.push(words as u8);
        } else {
            out.push(0x7f);
            out.push((words & 0xff) as u8);
            out.push(((words >> 8) & 0xff) as u8);
            out.push(((words >> 16) & 0xff) as u8);
        }
        out.extend_from_slice(payload);
        Ok(out)
    }

    /// Encode a 4-byte negative transport error frame in abridged format.
    pub fn encode_error(code: i32) -> Vec<u8> {
        let mut out = Vec::with_capacity(5);
        out.push(1);
        out.extend_from_slice(&code.to_le_bytes());
        out
    }

    pub async fn write_init<W: AsyncWrite + Unpin>(writer: &mut W) -> Result<(), TransportError> {
        writer.write_all(&[ABRIDGED_INIT]).await?;
        writer.flush().await?;
        Ok(())
    }

    pub async fn write_frame<W: AsyncWrite + Unpin>(
        writer: &mut W,
        payload: &[u8],
    ) -> Result<(), TransportError> {
        let frame = Self::encode_frame(payload)?;
        writer.write_all(&frame).await?;
        writer.flush().await?;
        Ok(())
    }

    pub async fn read_frame<R: AsyncRead + Unpin>(
        reader: &mut R,
    ) -> Result<TransportFrame, TransportError> {
        let first = reader.read_u8().await?;
        if first == 0x00 {
            return Err(TransportError::EmptyPayload);
        }
        if first & 0x80 != 0 {
            let mut rest = [0u8; 3];
            reader.read_exact(&mut rest).await?;
            let token = u32::from_le_bytes([first, rest[0], rest[1], rest[2]]);
            return Ok(TransportFrame::QuickAck(token));
        }

        let words = if first == 0x7f {
            let mut len_bytes = [0u8; 3];
            reader.read_exact(&mut len_bytes).await?;
            (len_bytes[0] as usize)
                | ((len_bytes[1] as usize) << 8)
                | ((len_bytes[2] as usize) << 16)
        } else {
            first as usize
        };

        let len = words
            .checked_mul(4)
            .ok_or(TransportError::PayloadTooLarge(usize::MAX))?;
        if len == 0 {
            return Err(TransportError::EmptyPayload);
        }
        if len > MAX_FRAME_LEN {
            return Err(TransportError::PayloadTooLarge(len));
        }

        if len == 4 {
            let mut word = [0u8; 4];
            reader.read_exact(&mut word).await?;
            return Ok(classify_4byte_payload(word));
        }

        let mut payload = vec![0u8; len];
        reader.read_exact(&mut payload).await?;
        Ok(TransportFrame::Data(payload))
    }
}

/// MTProto TCP Intermediate codec (`0xeeeeeeee` init, 4-byte LE byte-length prefix).
pub struct TcpIntermediate;

impl TcpIntermediate {
    /// Encode a payload into an intermediate frame (without the one-time `0xeeeeeeee` init header).
    pub fn encode_frame(payload: &[u8]) -> Result<Vec<u8>, TransportError> {
        validate_outgoing_payload(payload)?;
        let mut out = Vec::with_capacity(4 + payload.len());
        out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        out.extend_from_slice(payload);
        Ok(out)
    }

    /// Encode a 4-byte negative transport error frame in intermediate format.
    pub fn encode_error(code: i32) -> Vec<u8> {
        let mut out = Vec::with_capacity(8);
        out.extend_from_slice(&4u32.to_le_bytes());
        out.extend_from_slice(&code.to_le_bytes());
        out
    }

    pub async fn write_init<W: AsyncWrite + Unpin>(writer: &mut W) -> Result<(), TransportError> {
        writer.write_all(&INTERMEDIATE_INIT).await?;
        writer.flush().await?;
        Ok(())
    }

    pub async fn write_frame<W: AsyncWrite + Unpin>(
        writer: &mut W,
        payload: &[u8],
    ) -> Result<(), TransportError> {
        let frame = Self::encode_frame(payload)?;
        writer.write_all(&frame).await?;
        writer.flush().await?;
        Ok(())
    }

    pub async fn read_frame<R: AsyncRead + Unpin>(
        reader: &mut R,
    ) -> Result<TransportFrame, TransportError> {
        let mut len_buf = [0u8; 4];
        reader.read_exact(&mut len_buf).await?;
        let raw = u32::from_le_bytes(len_buf);

        if raw & 0x8000_0000 != 0 {
            return Ok(TransportFrame::QuickAck(raw));
        }

        let len = raw as usize;
        if len == 0 {
            return Err(TransportError::EmptyPayload);
        }
        if len % 4 != 0 {
            return Err(TransportError::UnalignedPayload(len));
        }
        if len > MAX_FRAME_LEN {
            return Err(TransportError::PayloadTooLarge(len));
        }

        if len == 4 {
            let mut word = [0u8; 4];
            reader.read_exact(&mut word).await?;
            return Ok(classify_4byte_payload(word));
        }

        let mut payload = vec![0u8; len];
        reader.read_exact(&mut payload).await?;
        Ok(TransportFrame::Data(payload))
    }
}

/// Open a lane-tagged async TCP connection using `egress::open_lane_tcp_socket`
/// (ensuring `EgressLane::Warp` applies `SO_MARK = 0x5741` and `SO_RESERVE_MEM`).
pub async fn connect_lane_tcp(
    lane: EgressLane,
    remote: SocketAddr,
) -> Result<TcpStream, TransportError> {
    let socket = open_lane_tcp_socket(lane, remote)?;
    let std_stream: std::net::TcpStream = socket.into();
    let stream = TcpStream::from_std(std_stream)?;

    // Non-blocking connect completes once the socket becomes writable with no SO_ERROR.
    stream.writable().await?;
    if let Some(err) = stream.take_error()? {
        return Err(TransportError::Io(err.to_string()));
    }
    Ok(stream)
}

/// Perform an RFC 1928 SOCKS5 `CONNECT` handshake (optionally with RFC 1929
/// username/password authentication) over an existing stream.
pub async fn socks5_handshake<S>(
    stream: &mut S,
    target: SocketAddr,
    auth: Option<(&str, &str)>,
) -> Result<(), TransportError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // Method negotiation.
    match auth {
        Some(_) => stream.write_all(&[0x05, 0x02, 0x00, 0x02]).await?,
        None => stream.write_all(&[0x05, 0x01, 0x00]).await?,
    }
    stream.flush().await?;

    let mut method_reply = [0u8; 2];
    stream.read_exact(&mut method_reply).await?;
    if method_reply[0] != 0x05 {
        return Err(TransportError::Socks5(format!(
            "unexpected SOCKS version {}",
            method_reply[0]
        )));
    }
    match method_reply[1] {
        0x00 => {}
        0x02 => {
            let (user, pass) = auth.ok_or_else(|| {
                TransportError::Socks5("proxy requested username/password auth".to_owned())
            })?;
            let u = user.as_bytes();
            let p = pass.as_bytes();
            if u.len() > 255 || p.len() > 255 {
                return Err(TransportError::Socks5(
                    "SOCKS5 credentials exceed 255 bytes".to_owned(),
                ));
            }
            let mut req = Vec::with_capacity(3 + u.len() + p.len());
            req.push(0x01);
            req.push(u.len() as u8);
            req.extend_from_slice(u);
            req.push(p.len() as u8);
            req.extend_from_slice(p);
            stream.write_all(&req).await?;
            stream.flush().await?;

            let mut auth_reply = [0u8; 2];
            stream.read_exact(&mut auth_reply).await?;
            if auth_reply[0] != 0x01 || auth_reply[1] != 0x00 {
                return Err(TransportError::Socks5(
                    "SOCKS5 username/password authentication rejected".to_owned(),
                ));
            }
        }
        other => {
            return Err(TransportError::Socks5(format!(
                "unsupported auth method 0x{other:02x}"
            )));
        }
    }

    // CONNECT request.
    let mut connect_req = Vec::with_capacity(22);
    connect_req.extend_from_slice(&[0x05, 0x01, 0x00]);
    match target {
        SocketAddr::V4(v4) => {
            connect_req.push(0x01);
            connect_req.extend_from_slice(&v4.ip().octets());
            connect_req.extend_from_slice(&v4.port().to_be_bytes());
        }
        SocketAddr::V6(v6) => {
            connect_req.push(0x04);
            connect_req.extend_from_slice(&v6.ip().octets());
            connect_req.extend_from_slice(&v6.port().to_be_bytes());
        }
    }
    stream.write_all(&connect_req).await?;
    stream.flush().await?;

    let mut hdr = [0u8; 4];
    stream.read_exact(&mut hdr).await?;
    if hdr[0] != 0x05 {
        return Err(TransportError::Socks5(format!(
            "unexpected reply version {}",
            hdr[0]
        )));
    }
    if hdr[1] != 0x00 {
        return Err(TransportError::Socks5(format!(
            "CONNECT rejected with status 0x{:02x}",
            hdr[1]
        )));
    }

    // Drain BND.ADDR + BND.PORT.
    match hdr[3] {
        0x01 => {
            let mut rest = [0u8; 6];
            stream.read_exact(&mut rest).await?;
        }
        0x04 => {
            let mut rest = [0u8; 18];
            stream.read_exact(&mut rest).await?;
        }
        0x03 => {
            let name_len = stream.read_u8().await? as usize;
            let mut rest = vec![0u8; name_len + 2];
            stream.read_exact(&mut rest).await?;
        }
        atyp => {
            return Err(TransportError::Socks5(format!(
                "unknown address type 0x{atyp:02x}"
            )));
        }
    }

    Ok(())
}

/// Connect to a Telegram production DC over the specified egress lane,
/// optionally traversing a SOCKS5 proxy for `EgressLane::Relay`, and send
/// the transport init header.
pub async fn connect_dc(
    lane: EgressLane,
    dc_id: u8,
    relay_socks: Option<SocketAddr>,
    codec: TransportCodec,
) -> Result<TcpStream, TransportError> {
    let dc_addr = production_dc_addr(dc_id).ok_or(TransportError::InvalidDc(dc_id))?;
    let mut stream = if lane == EgressLane::Relay {
        if let Some(proxy_addr) = relay_socks {
            let mut s = connect_lane_tcp(lane, proxy_addr).await?;
            socks5_handshake(&mut s, dc_addr, None).await?;
            s
        } else {
            connect_lane_tcp(lane, dc_addr).await?
        }
    } else {
        connect_lane_tcp(lane, dc_addr).await?
    };
    codec.write_init(&mut stream).await?;
    Ok(stream)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn production_dc_table_has_dc1_through_dc5() {
        assert_eq!(PRODUCTION_DCS.len(), 5);
        for dc in 1..=5u8 {
            let addr = production_dc_addr(dc).expect("dc should exist");
            assert_eq!(addr.port(), MTPROTO_PORT);
            assert!(addr.is_ipv4());
        }
        assert!(production_dc_addr(0).is_none());
        assert!(production_dc_addr(6).is_none());
        assert_eq!(
            production_dc_addr(4).unwrap(),
            "149.154.167.91:443".parse::<SocketAddr>().unwrap()
        );
    }

    #[tokio::test]
    async fn abridged_short_and_long_round_trip() {
        // Short payload (< 0x7f words -> 1-byte length prefix).
        let short_payload: Vec<u8> = (0..64u8).collect();
        let encoded_short = TcpAbridged::encode_frame(&short_payload).unwrap();
        assert_eq!(encoded_short[0], 16); // 64 / 4 = 16 words
        assert_eq!(encoded_short.len(), 1 + 64);
        let mut cursor = Cursor::new(encoded_short);
        assert_eq!(
            TcpAbridged::read_frame(&mut cursor).await.unwrap(),
            TransportFrame::Data(short_payload)
        );

        // Long payload (>= 0x7f words -> 4-byte 0x7f prefix).
        let long_payload: Vec<u8> = (0..1024).map(|i| (i & 0xff) as u8).collect();
        let encoded_long = TcpAbridged::encode_frame(&long_payload).unwrap();
        assert_eq!(encoded_long[0], 0x7f);
        assert_eq!(encoded_long.len(), 4 + 1024);
        let mut cursor = Cursor::new(encoded_long);
        assert_eq!(
            TcpAbridged::read_frame(&mut cursor).await.unwrap(),
            TransportFrame::Data(long_payload)
        );
    }

    #[tokio::test]
    async fn abridged_init_error_and_quick_ack() {
        let mut init_buf = Vec::new();
        TcpAbridged::write_init(&mut init_buf).await.unwrap();
        assert_eq!(init_buf, vec![ABRIDGED_INIT]);

        for code in [-404, -429, -444] {
            let err_frame = TcpAbridged::encode_error(code);
            let mut cursor = Cursor::new(err_frame);
            assert_eq!(
                TcpAbridged::read_frame(&mut cursor).await.unwrap(),
                TransportFrame::Error(code)
            );
        }

        // Quick-ack token with high bit set in first byte.
        let ack_bytes = [0x81u8, 0x02, 0x03, 0x04];
        let mut cursor = Cursor::new(ack_bytes);
        assert_eq!(
            TcpAbridged::read_frame(&mut cursor).await.unwrap(),
            TransportFrame::QuickAck(u32::from_le_bytes(ack_bytes))
        );
    }

    #[tokio::test]
    async fn intermediate_round_trip_init_error_and_quick_ack() {
        let mut init_buf = Vec::new();
        TcpIntermediate::write_init(&mut init_buf).await.unwrap();
        assert_eq!(init_buf, INTERMEDIATE_INIT);

        let payload: Vec<u8> = (0..512).map(|i| (i % 251) as u8).collect();
        let encoded = TcpIntermediate::encode_frame(&payload).unwrap();
        assert_eq!(&encoded[0..4], &512u32.to_le_bytes());
        let mut cursor = Cursor::new(encoded);
        assert_eq!(
            TcpIntermediate::read_frame(&mut cursor).await.unwrap(),
            TransportFrame::Data(payload)
        );

        for code in [-404, -429, -444] {
            let err_frame = TcpIntermediate::encode_error(code);
            let mut cursor = Cursor::new(err_frame);
            assert_eq!(
                TcpIntermediate::read_frame(&mut cursor).await.unwrap(),
                TransportFrame::Error(code)
            );
        }

        let ack_token = 0x8001_0203u32;
        let mut cursor = Cursor::new(ack_token.to_le_bytes());
        assert_eq!(
            TcpIntermediate::read_frame(&mut cursor).await.unwrap(),
            TransportFrame::QuickAck(ack_token)
        );
    }

    #[test]
    fn rejects_empty_and_unaligned_payloads() {
        assert_eq!(TcpAbridged::encode_frame(&[]), Err(TransportError::EmptyPayload));
        assert_eq!(
            TcpAbridged::encode_frame(&[1, 2, 3]),
            Err(TransportError::UnalignedPayload(3))
        );
        assert_eq!(
            TcpIntermediate::encode_frame(&[]),
            Err(TransportError::EmptyPayload)
        );
        assert_eq!(
            TcpIntermediate::encode_frame(&[1, 2, 3, 4, 5]),
            Err(TransportError::UnalignedPayload(5))
        );
    }
}
