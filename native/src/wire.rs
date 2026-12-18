//! Stateless peer wire framing. The peer checks torrent-specific bounds and
//! matches received blocks to requests before using their contents.
use crate::{bencode, BLOCK, MAX_INFO, MAX_PIECE, MAX_PIECES};
use std::io::{Error, ErrorKind, Result};

const PROTOCOL: &[u8; 20] = b"\x13BitTorrent protocol";
const EXTENDED: u8 = 0x10;
const METADATA_ID: u8 = 1;

// Includes length prefix. Fits both the largest bitfield and a BEP 9 block.
pub(crate) const MAX_FRAME: usize = 32 * 1024;

fn invalid() -> Error {
    Error::new(ErrorKind::InvalidData, "invalid peer message")
}

pub(crate) fn handshake(hash: &[u8; 20], id: &[u8; 20]) -> [u8; 68] {
    let mut data = [0; 68];
    data[..20].copy_from_slice(PROTOCOL);
    data[25] = EXTENDED;
    data[28..48].copy_from_slice(hash);
    data[48..].copy_from_slice(id);
    data
}

pub(crate) fn parse_handshake(data: &[u8], hash: &[u8; 20], id: &[u8; 20]) -> Result<bool> {
    if data.len() < 68
        || !data.starts_with(PROTOCOL)
        || data[28..48] != *hash
        || data[48..68] == *id
    {
        return Err(invalid());
    }
    Ok(data[25] & EXTENDED != 0)
}

#[derive(Debug, PartialEq)]
pub(crate) enum Message<'a> {
    Choke,
    Unchoke,
    Interested(bool),
    Have(u32),
    Bitfield(&'a [u8]),
    Request(u32, u32, u32),
    Cancel(u32, u32, u32),
    Reject(u32, u32, u32),
    Piece {
        index: u32,
        begin: u32,
        data: &'a [u8],
    },
    Extension {
        // BEP 10 updates can explicitly disable a previously advertised ID with zero.
        metadata_id: Option<u8>,
        metadata_size: Option<usize>,
        reqq: Option<usize>,
    },
    Metadata {
        index: usize,
        total: usize,
        data: &'a [u8],
    },
    MetadataRequest(usize),
    MetadataReject(usize),
    Hash(u8, &'a [u8]),
    Ignore,
}

// Called only with four-byte fields, after checking the enclosing frame.
fn word(bytes: &[u8]) -> u32 {
    u32::from_be_bytes(bytes.try_into().unwrap())
}

fn valid_block(index: u32, begin: u32, length: usize) -> bool {
    (index as usize) < MAX_PIECES
        && (1..=BLOCK).contains(&length)
        && begin as usize <= MAX_PIECE - length
}

pub(crate) fn decode(data: &[u8]) -> Result<Option<(Message<'_>, usize)>> {
    let Some(prefix) = data.get(..4) else {
        return Ok(None);
    };
    let size = word(prefix) as usize;
    if size > MAX_FRAME - 4 {
        return Err(invalid());
    }
    let Some(frame) = data.get(4..4 + size) else {
        return Ok(None);
    };
    let msg = match frame {
        [] => Message::Ignore,
        [2] => Message::Interested(true),
        [3] => Message::Interested(false),
        [0] => Message::Choke,
        [1] => Message::Unchoke,
        [4, bytes @ ..] if bytes.len() == 4 && (word(bytes) as usize) < MAX_PIECES => {
            Message::Have(word(bytes))
        }
        [5, bits @ ..] if (1..=MAX_PIECES.div_ceil(8)).contains(&bits.len()) => {
            Message::Bitfield(bits)
        }
        [kind @ (6..=8 | 16), fields @ ..] if fields.len() >= 8 => {
            let index = word(&fields[..4]);
            let begin = word(&fields[4..8]);
            let data = &fields[8..];
            let length = match kind {
                7 => data.len(),
                _ if data.len() == 4 => word(data) as usize,
                _ => return Err(invalid()),
            };
            if !valid_block(index, begin, length) {
                return Err(invalid());
            }
            match *kind {
                6 => Message::Request(index, begin, length as u32),
                7 => Message::Piece { index, begin, data },
                8 => Message::Cancel(index, begin, length as u32),
                16 => Message::Reject(index, begin, length as u32),
                _ => Message::Ignore,
            }
        }
        [20, 0, payload @ ..] => parse_extension(payload)?,
        [20, METADATA_ID, payload @ ..] => parse_metadata(payload)?,
        [20, _, ..] => Message::Ignore,
        [kind @ 21..=23, payload @ ..] => Message::Hash(*kind, payload),
        [0..=8 | 16 | 20, ..] => return Err(invalid()),
        _ => Message::Ignore,
    };
    Ok(Some((msg, 4 + size)))
}

fn number<T: TryFrom<i64>>(value: &bencode::Value<'_>, key: &[u8]) -> Result<Option<T>> {
    value
        .get(key)
        .map(|v| {
            v.int()
                .and_then(|n| T::try_from(n).ok())
                .ok_or_else(invalid)
        })
        .transpose()
}

fn parse_extension(payload: &[u8]) -> Result<Message<'_>> {
    let dict = bencode::parse(payload)?;
    if !dict.is_dict() {
        return Err(invalid());
    }
    let metadata_id = match dict.get(b"m") {
        Some(map) if map.is_dict() => number(map, b"ut_metadata")?,
        Some(_) => return Err(invalid()),
        None => None,
    };
    let metadata_size = number(&dict, b"metadata_size")?;
    if metadata_size.is_some_and(|n| !(1..=MAX_INFO).contains(&n)) {
        return Err(invalid());
    }
    Ok(Message::Extension {
        metadata_id,
        metadata_size,
        reqq: number(&dict, b"reqq")?,
    })
}

fn parse_metadata(payload: &[u8]) -> Result<Message<'_>> {
    let (dict, consumed) = bencode::prefix(payload)?;
    let data = &payload[consumed..];
    let kind: usize = number(&dict, b"msg_type")?.ok_or_else(invalid)?;
    if kind > 2 {
        return Ok(Message::Ignore);
    }
    let index = number::<usize>(&dict, b"piece")?
        .filter(|&i| i < MAX_INFO.div_ceil(BLOCK))
        .ok_or_else(invalid)?;
    match kind {
        0 if data.is_empty() => Ok(Message::MetadataRequest(index)),
        2 if data.is_empty() => Ok(Message::MetadataReject(index)),
        1 => {
            let total: usize = number(&dict, b"total_size")?.ok_or_else(invalid)?;
            let offset = index * BLOCK;
            if total > MAX_INFO || offset >= total || data.len() != BLOCK.min(total - offset) {
                return Err(invalid());
            }
            Ok(Message::Metadata { index, total, data })
        }
        _ => Err(invalid()),
    }
}

pub(crate) fn interested(out: &mut Vec<u8>) {
    out.extend_from_slice(&[0, 0, 0, 1, 2]);
}

fn block_message(out: &mut Vec<u8>, kind: u8, index: u32, begin: u32, length: u32) {
    debug_assert!(valid_block(index, begin, length as usize));
    out.extend_from_slice(&[0, 0, 0, 13, kind]);
    for field in [index, begin, length] {
        out.extend_from_slice(&field.to_be_bytes());
    }
}

pub(crate) fn request(out: &mut Vec<u8>, index: u32, begin: u32, length: u32) {
    block_message(out, 6, index, begin, length);
}

pub(crate) fn cancel(out: &mut Vec<u8>, index: u32, begin: u32, length: u32) {
    block_message(out, 8, index, begin, length);
}

pub(crate) fn reject(out: &mut Vec<u8>, index: u32, begin: u32, length: u32) {
    block_message(out, 16, index, begin, length);
}

fn extended(out: &mut Vec<u8>, id: u8, header: &str, data: &[u8]) {
    let len = 2 + header.len() + data.len();
    out.extend_from_slice(&(len as u32).to_be_bytes());
    out.extend_from_slice(&[20, id]);
    out.extend_from_slice(header.as_bytes());
    out.extend_from_slice(data);
}

pub(crate) fn extension(
    out: &mut Vec<u8>,
    info_size: Option<usize>,
    private: bool,
    reqq: Option<usize>,
) {
    let mut header = if private {
        String::from("d1:mde")
    } else {
        format!("d1:md11:ut_metadatai{METADATA_ID}ee")
    };
    if let Some(size) = info_size.filter(|_| !private) {
        header.push_str(&format!("13:metadata_sizei{size}e"));
    }
    if let Some(limit) = reqq {
        header.push_str(&format!("4:reqqi{limit}e"));
    }
    header.push('e');
    extended(out, 0, &header, &[]);
}

pub(crate) fn metadata_request(out: &mut Vec<u8>, id: u8, index: usize) {
    if id != 0 && index < MAX_INFO.div_ceil(BLOCK) {
        extended(out, id, &format!("d8:msg_typei0e5:piecei{index}ee"), &[]);
    }
}

pub(crate) fn metadata_reply(out: &mut Vec<u8>, id: u8, index: usize, info: Option<&[u8]>) {
    if id == 0 {
        return;
    }
    if let Some(info) = info.filter(|s| s.len() <= MAX_INFO && index < s.len().div_ceil(BLOCK)) {
        let start = index * BLOCK;
        let data = &info[start..info.len().min(start + BLOCK)];
        let header = format!(
            "d8:msg_typei1e5:piecei{index}e10:total_sizei{}ee",
            info.len()
        );
        extended(out, id, &header, data);
    } else {
        extended(out, id, &format!("d8:msg_typei2e5:piecei{index}ee"), &[]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(payload: &[u8]) -> Vec<u8> {
        let mut out = (payload.len() as u32).to_be_bytes().to_vec();
        out.extend_from_slice(payload);
        out
    }

    fn single(bytes: &[u8]) -> Message<'_> {
        let (msg, used) = decode(bytes).unwrap().unwrap();
        assert_eq!(used, bytes.len());
        msg
    }

    #[test]
    fn handshake_identity_and_reserved_bits() {
        let mut hs = handshake(&[5; 20], &[6; 20]);
        assert_eq!(&hs[20..28], &[0, 0, 0, 0, 0, 16, 0, 0]);
        assert!(parse_handshake(&hs, &[5; 20], &[7; 20]).unwrap());
        assert!(parse_handshake(&hs[..67], &[5; 20], &[7; 20]).is_err());
        assert!(parse_handshake(&hs, &[4; 20], &[7; 20]).is_err());
        assert!(parse_handshake(&hs, &[5; 20], &[6; 20]).is_err());
        hs[25] = 1;
        assert!(!parse_handshake(&hs, &[5; 20], &[7; 20]).unwrap());
        hs[0] = 0;
        assert!(parse_handshake(&hs, &[5; 20], &[7; 20]).is_err());
    }

    #[test]
    fn incremental_and_coalesced_frames() {
        let mut input = frame(b"\x07\0\0\0\x03\0\0\x40\0abc");
        for len in 0..input.len() {
            assert!(decode(&input[..len]).unwrap().is_none());
        }
        input.extend_from_slice(&[0; 4]);
        let (msg, used) = decode(&input).unwrap().unwrap();
        assert_eq!(
            msg,
            Message::Piece {
                index: 3,
                begin: 16384,
                data: b"abc"
            }
        );
        assert_eq!(single(&input[used..]), Message::Ignore);
        assert_eq!(single(&frame(&[4, 0, 0, 1, 2])), Message::Have(258));
        assert_eq!(single(&frame(&[5, 128])), Message::Bitfield(&[128]));
    }

    #[test]
    fn outbound_block_messages() {
        let mut out = vec![];
        interested(&mut out);
        request(&mut out, 2, 16384, 100);
        cancel(&mut out, 2, 16384, 100);
        assert_eq!(&out[..5], &[0, 0, 0, 1, 2]);
        assert_eq!(
            &out[5..22],
            &[0, 0, 0, 13, 6, 0, 0, 0, 2, 0, 0, 64, 0, 0, 0, 0, 100]
        );
        assert_eq!(out[26], 8);
        assert_eq!(&out[10..22], &out[27..]);
        assert_eq!(single(&out[..5]), Message::Interested(true));
        assert_eq!(single(&frame(&[3])), Message::Interested(false));
        assert_eq!(single(&out[22..]), Message::Cancel(2, 16384, 100));
        assert_eq!(single(&out[5..22]), Message::Request(2, 16384, 100));
        out.clear();
        reject(&mut out, 2, 16384, 100);
        assert_eq!(single(&out), Message::Reject(2, 16384, 100));
    }

    #[test]
    fn directional_metadata_ids_and_updates() {
        let mut out = vec![];
        extension(&mut out, Some(42), true, None);
        assert_eq!(out, frame(b"\x14\0d1:mdee"));
        out.clear();
        extension(&mut out, Some(42), true, Some(256));
        assert_eq!(out, frame(b"\x14\0d1:mde4:reqqi256ee"));
        out.clear();
        extension(&mut out, Some(42), false, None);
        assert_eq!(
            single(&out),
            Message::Extension {
                metadata_id: Some(1),
                metadata_size: Some(42),
                reqq: None
            }
        );
        assert_eq!(
            single(&frame(b"\x14\0d1:md11:ut_metadatai0ee4:reqqi32ee")),
            Message::Extension {
                metadata_id: Some(0),
                metadata_size: None,
                reqq: Some(32)
            }
        );
        out.clear();
        metadata_request(&mut out, 9, 1);
        assert_eq!(&out[4..], b"\x14\x09d8:msg_typei0e5:piecei1ee");
        assert_eq!(single(&out), Message::Ignore);
        out[5] = 1;
        assert_eq!(single(&out), Message::MetadataRequest(1));
        assert_eq!(single(&frame(b"\x14\x01d8:msg_typei3ee")), Message::Ignore);
    }

    #[test]
    fn metadata_block_boundaries() {
        let info = vec![0xff; BLOCK + 3];
        for index in 0..=1 {
            let mut out = vec![];
            metadata_reply(&mut out, 1, index, Some(&info));
            assert_eq!(
                single(&out),
                Message::Metadata {
                    index,
                    total: info.len(),
                    data: info.chunks(BLOCK).nth(index).unwrap()
                }
            );
        }
        for source in [Some(info.as_slice()), None] {
            let mut out = vec![];
            metadata_reply(&mut out, 1, 2, source);
            assert_eq!(single(&out), Message::MetadataReject(2));
        }
    }

    #[test]
    fn malformed_and_oversized_messages() {
        assert!(decode(&u32::MAX.to_be_bytes()).is_err());
        assert!(decode(&frame(&vec![5; 2 + MAX_PIECES.div_ceil(8)])).is_err());
        assert!(decode(&frame(&vec![7; 10 + BLOCK])).is_err());
        let invalid_payloads: &[&[u8]] = &[
            &[1, 0],
            &[4, 0],
            &[4, 255, 255, 255, 255],
            &[5],
            &[6],
            &[7; 9],
            &[8],
            &[16],
            &[16; 12],
            b"\x07\0\0\0\0\xff\xff\xff\xffx",
            &[20],
            b"\x14\0le",
            b"\x14\0d1:md11:ut_metadatai256eee",
            b"\x14\0d13:metadata_sizei4194305ee",
            b"\x14\x01d8:msg_typei0e5:piecei-1ee",
            b"\x14\x01d8:msg_typei2e5:piecei0eejunk",
            b"\x14\x01d8:msg_typei1e5:piecei1e10:total_sizei4eeabcd",
            b"\x14\x01d8:msg_typei1e5:piecei0e10:total_sizei4eeabc",
        ];
        for payload in invalid_payloads {
            assert!(decode(&frame(payload)).is_err(), "{payload:?}");
        }
    }
}
