//! V1 metadata, including the v1 file order and padding in hybrid torrents.
use crate::{
    bencode::{self, Value},
    MAX_INFO, MAX_PIECE, MAX_PIECES,
};
use sha1::{Digest, Sha1};
use std::{fmt, io};

#[derive(Clone)]
pub struct File {
    /// Display path relative to the torrent root. Never used as a filesystem path.
    pub name: String,
    pub offset: u64,
    pub length: u64,
    pub padding: bool,
}

pub struct Metadata {
    pub hash: [u8; 20],
    /// Display name from the authenticated info dictionary.
    pub name: String,
    pub multi_file: bool,
    pub piece_length: usize,
    /// Total swarm length, including padding.
    pub length: u64,
    pub files: Vec<File>,
    pub private: bool,
    pub pieces: Vec<[u8; 20]>,
    /// Original info dictionary, for sharing via the metadata extension.
    pub info: Vec<u8>,
}

// Derived Debug would write paths, identities and several MiB of raw
// metadata into tracing spans. Hosts can still select fields explicitly.
impl fmt::Debug for File {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("File([redacted])")
    }
}

impl fmt::Debug for Metadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Metadata([redacted])")
    }
}

fn invalid(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

impl Metadata {
    /// Ignore trackers, web seeds and any other network hints in the envelope.
    pub fn from_torrent(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() > 2 * MAX_INFO {
            return Err(invalid("torrent too large"));
        }
        let torrent = bencode::parse(bytes)?;
        let info = torrent
            .get(b"info")
            .ok_or_else(|| invalid("missing info"))?;
        let hash = info_hash(info.raw)?;
        Self::decode(info, hash)
    }

    /// Authenticate BEP 9 metadata before interpreting its contents.
    pub fn from_info(bytes: &[u8], expected: [u8; 20]) -> io::Result<Self> {
        if info_hash(bytes)? != expected {
            return Err(invalid("info hash mismatch"));
        }
        Self::decode(&bencode::parse(bytes)?, expected)
    }

    // Cache entries commonly contain just the raw dictionary. Providers
    // may instead return an envelope. Authenticate only the exact original
    // info bytes and never import network hints from that envelope.
    pub(crate) fn for_swarm(bytes: &[u8], expected: [u8; 20]) -> io::Result<Self> {
        if bytes.len() <= MAX_INFO && info_hash(bytes)? == expected {
            return Self::decode(&bencode::parse(bytes)?, expected);
        }
        let meta = Self::from_torrent(bytes)?;
        if meta.hash != expected {
            return Err(invalid("info hash mismatch"));
        }
        Ok(meta)
    }

    fn decode(info: &Value<'_>, hash: [u8; 20]) -> io::Result<Self> {
        let piece_length = info
            .get(b"piece length")
            .and_then(Value::int)
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| (1..=MAX_PIECE).contains(n))
            .ok_or_else(|| invalid("invalid piece length"))?;
        let hashes = info
            .get(b"pieces")
            .and_then(Value::bytes)
            .ok_or_else(|| invalid("missing v1 piece hashes"))?;
        let private = match info.get(b"private").map(Value::int) {
            None | Some(Some(0)) => false,
            Some(Some(1)) => true,
            _ => return Err(invalid("invalid private flag")),
        };

        let (name, files, length) = layout(info)?;
        let count = length.div_ceil(piece_length as u64);
        if count == 0 || count > MAX_PIECES as u64 || hashes.len() != count as usize * 20 {
            return Err(invalid("piece hashes do not match torrent length"));
        }
        let pieces = hashes
            .chunks_exact(20)
            .map(|chunk| {
                let mut digest = [0; 20];
                digest.copy_from_slice(chunk);
                digest
            })
            .collect();
        Ok(Self {
            hash,
            name,
            multi_file: info.get(b"files").is_some(),
            piece_length,
            length,
            files,
            private,
            pieces,
            info: info.raw.to_vec(),
        })
    }
}

fn info_hash(bytes: &[u8]) -> io::Result<[u8; 20]> {
    if bytes.len() > MAX_INFO {
        return Err(invalid("info dictionary too large"));
    }
    Ok(Sha1::digest(bytes).into())
}

fn layout(info: &Value<'_>) -> io::Result<(String, Vec<File>, u64)> {
    let root = component(
        info.get(b"name.utf-8")
            .or_else(|| info.get(b"name"))
            .ok_or_else(|| invalid("missing torrent name"))?,
    )?;
    let mut files = Vec::new();
    let mut length = 0u64;
    match (info.get(b"length"), info.get(b"files")) {
        (Some(_), None) => {
            let file = file_entry(info, root.to_owned(), 0)?;
            length = file.length;
            files.push(file);
        }
        (None, Some(entries)) => {
            for entry in entries
                .list()
                .ok_or_else(|| invalid("invalid files list"))?
            {
                let path = entry
                    .get(b"path.utf-8")
                    .or_else(|| entry.get(b"path"))
                    .and_then(Value::list)
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| invalid("invalid file path"))?;
                let mut name = String::new();
                for part in path {
                    if !name.is_empty() {
                        name.push('/');
                    }
                    name.push_str(component(part)?);
                }
                let file = file_entry(entry, name, length)?;
                length = length
                    .checked_add(file.length)
                    .ok_or_else(|| invalid("torrent length overflow"))?;
                files.push(file);
            }
        }
        _ => return Err(invalid("expected exactly one of length or files")),
    }
    Ok((root.to_owned(), files, length))
}

fn component<'a>(v: &Value<'a>) -> io::Result<&'a str> {
    v.bytes()
        .and_then(|s| std::str::from_utf8(s).ok())
        .filter(|s| !matches!(*s, "" | "." | "..") && !s.contains(['/', '\\', '\0']))
        .ok_or_else(|| invalid("invalid path component"))
}

fn file_entry(entry: &Value<'_>, name: String, offset: u64) -> io::Result<File> {
    let length = entry
        .get(b"length")
        .and_then(Value::int)
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(|| invalid("invalid file length"))?;
    let padding = match entry.get(b"attr") {
        None => false,
        Some(attr) => attr
            .bytes()
            .ok_or_else(|| invalid("invalid file attributes"))?
            .contains(&b'p'),
    };
    Ok(File {
        name,
        offset,
        length,
        padding,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn torrent(info: &str) -> io::Result<Metadata> {
        Metadata::from_torrent(format!("d8:announce3:bad4:info{info}e").as_bytes())
    }

    #[test]
    fn hashes_exact_unsorted_info_bytes() {
        let info = "d4:name5:x.mkv6:lengthi3e12:piece lengthi4e6:pieces20:012345678901234567897:privatei1ee";
        let expected: [u8; 20] = Sha1::digest(info.as_bytes()).into();
        let meta = torrent(info).unwrap();
        assert_eq!(meta.hash, expected);
        assert_eq!(meta.info, info.as_bytes());
        assert_eq!(meta.files[0].name, "x.mkv");
        assert!(meta.private);
        assert_eq!(Metadata::from_info(&meta.info, expected).unwrap().length, 3);
        assert!(Metadata::from_info(&meta.info, [0; 20]).is_err());
    }

    #[test]
    fn hybrid_retains_v1_offsets_with_padding() {
        let meta = torrent(concat!(
            "d9:file treede5:filesl",
            "d6:lengthi3e4:pathl1:aee",
            "d4:attr2:ph6:lengthi1e4:pathl4:.pad1:1ee",
            "d6:lengthi0e4:pathl1:bee",
            "d6:lengthi2e4:pathl1:c5:d.mkvee",
            "e12:meta versioni2e4:name4:root12:piece lengthi4e",
            "6:pieces40:01234567890123456789abcdefghijklmnopqrste"
        ))
        .unwrap();
        assert_eq!(meta.length, 6);
        assert_eq!(meta.pieces[1], *b"abcdefghijklmnopqrst");
        assert_eq!(meta.files.len(), 4);
        assert!(meta.files[1].padding);
        assert_eq!(meta.files[1].offset, 3);
        assert_eq!(meta.files[3].offset, 4);
        assert_eq!(meta.files[3].name, "c/d.mkv");
        assert!(!meta.private);
        assert_eq!(format!("{meta:?}"), "Metadata([redacted])");
        assert_eq!(format!("{:#?}", meta.files[3]), "File([redacted])");
    }

    #[test]
    fn rejects_length_overflow_before_offset_wraps() {
        let info = concat!(
            "d4:name1:x5:filesl",
            "d6:lengthi9223372036854775807e4:pathl1:aee",
            "d6:lengthi9223372036854775807e4:pathl1:bee",
            "d6:lengthi3e4:pathl1:cee",
            "e12:piece lengthi1e6:pieces20:01234567890123456789e"
        );
        // Wrapping the length here would produce a valid one-piece torrent.
        assert_eq!(
            torrent(info).unwrap_err().to_string(),
            "torrent length overflow"
        );
    }

    #[test]
    fn enforces_size_limits() {
        let count = MAX_PIECES + 1;
        let hashes = "x".repeat(count * 20);
        let info = format!(
            "d4:name1:x6:lengthi{count}e12:piece lengthi1e6:pieces{}:{hashes}e",
            hashes.len()
        );
        assert!(info.len() < MAX_INFO);
        assert!(torrent(&info).is_err());

        let oversized = vec![0; MAX_INFO + 1];
        assert_eq!(
            Metadata::from_info(&oversized, [0; 20])
                .unwrap_err()
                .to_string(),
            "info dictionary too large"
        );
    }

    #[test]
    fn rejects_invalid_geometry_and_ambiguous_layouts() {
        for fields in [
            "6:lengthi-1e",
            "6:lengthi0e",
            "6:lengthi5e",
            "6:lengthi1e5:filesle",
            "5:filesld6:lengthi1e4:pathl2:..eee",
        ] {
            assert!(torrent(&format!(
                "d4:name1:x{fields}12:piece lengthi4e6:pieces20:01234567890123456789e"
            ))
            .is_err());
        }
        for size in [0, MAX_PIECE + 1] {
            assert!(torrent(&format!(
                "d4:name1:x6:lengthi1e12:piece lengthi{size}e6:pieces20:01234567890123456789e"
            ))
            .is_err());
        }
        assert!(torrent("d4:name1:x6:lengthi1e12:piece lengthi1e6:pieces1:xe").is_err());
        assert!(torrent("d4:name1:x6:lengthi1e12:piece lengthi1ee").is_err());
    }
}
