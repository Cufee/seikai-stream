//! Parse v1 and hybrid magnets without starting discovery or making network requests.
use std::{fmt, io};

const MAX_BYTES: usize = 64 * 1024;
const MAX_FIELDS: usize = 256;

pub struct Magnet {
    pub hash: [u8; 20],
    /// The optional SHA-256 topic is only as trustworthy as the source.
    /// Missing, malformed or conflicting btmh values leave this unset.
    pub hybrid_hash: Option<[u8; 32]>,
    hints: Vec<(String, String)>,
}

impl Magnet {
    /// Untrusted query values in input order. Validate before use and redact from logs.
    pub fn hints<'a>(&'a self, key: &'a str) -> impl Iterator<Item = &'a str> {
        self.hints
            .iter()
            .filter(move |(k, _)| k.eq_ignore_ascii_case(key))
            .map(|(_, v)| v.as_str())
    }
}

impl fmt::Debug for Magnet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Magnet([redacted])")
    }
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, "invalid v1 magnet")
}

/// Accept matching hex and base32 topics. Limit input to 64 KiB and 256 fields.
pub fn parse(raw: &str) -> io::Result<Magnet> {
    if raw.len() > MAX_BYTES {
        return Err(invalid());
    }
    let uri = raw.split_once('#').map_or(raw, |(uri, _)| uri);
    let (scheme, query) = uri.split_once('?').ok_or_else(invalid)?;
    if !scheme.eq_ignore_ascii_case("magnet:") {
        return Err(invalid());
    }
    let mut hash = None;
    let mut hybrid_hash = None;
    let mut ambiguous = false;
    let mut hints = Vec::new();
    for (i, field) in query.split('&').enumerate() {
        if i >= MAX_FIELDS {
            return Err(invalid());
        }
        let (k, v) = field.split_once('=').unwrap_or((field, ""));
        let key = decode(k).ok_or_else(invalid)?;
        let value = decode(v).ok_or_else(invalid)?;
        if key.eq_ignore_ascii_case("xt") {
            let topic = value.to_ascii_lowercase();
            if let Some(text) = topic.strip_prefix("urn:btih:") {
                let next = btih(text).ok_or_else(invalid)?;
                if next == [0; 20] || hash.is_some_and(|prev| prev != next) {
                    return Err(invalid());
                }
                hash = Some(next);
            } else if let Some(text) = topic.strip_prefix("urn:btmh:") {
                match btmh(text) {
                    Some(next) if hybrid_hash.is_none_or(|prev| prev == next) => {
                        hybrid_hash = Some(next)
                    }
                    _ => ambiguous = true,
                }
            }
        } else if !key.is_empty() {
            hints.push((key, value));
        }
    }
    Ok(Magnet {
        hash: hash.ok_or_else(invalid)?,
        hybrid_hash: if ambiguous { None } else { hybrid_hash },
        hints,
    })
}

fn btmh(text: &str) -> Option<[u8; 32]> {
    // Hex-encoded multihash, SHA2-256 (0x12), digest length 32 (0x20).
    let raw = text.strip_prefix("1220")?;
    if raw.len() != 64 || !raw.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut hash = [0; 32];
    for (i, byte) in hash.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&raw[i * 2..i * 2 + 2], 16).ok()?;
    }
    (hash != [0; 32]).then_some(hash)
}

fn decode(s: &str) -> Option<String> {
    let mut out = Vec::with_capacity(s.len());
    let mut bytes = s.bytes();
    let hex = |b: u8| (b as char).to_digit(16).map(|n| n as u8);
    while let Some(byte) = bytes.next() {
        out.push(match byte {
            b'+' => b' ',
            b'%' => (hex(bytes.next()?)? << 4) | hex(bytes.next()?)?,
            b => b,
        });
    }
    String::from_utf8(out).ok()
}

fn btih(text: &str) -> Option<[u8; 20]> {
    let (width, alphabet): (u32, &[u8]) = match text.len() {
        40 => (4, b"0123456789abcdef"),
        32 => (5, b"abcdefghijklmnopqrstuvwxyz234567"),
        _ => return None,
    };
    let mut hash = [0; 20];
    let mut out = hash.iter_mut();
    let (mut bits, mut pending) = (0u16, 0);
    for byte in text.bytes() {
        let digit = alphabet.iter().position(|&b| b == byte)?;
        bits = (bits << width) | digit as u16;
        pending += width;
        if pending >= 8 {
            pending -= 8;
            *out.next()? = (bits >> pending) as u8;
        }
    }
    Some(hash)
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEX: &str = "000102030405060708090a0b0c0d0e0f10111213";
    const BASE32: &str = "AAAQEAYEAUDAOCAJBIFQYDIOB4IBCEQT";

    #[test]
    fn optional_hybrid_topic_never_breaks_v1_or_selects_an_ambiguous_pin() {
        let uri = format!(
            "magnet:?xt=urn:btih:{HEX}&XT=UrN%3ABTMH%3A1220{}",
            "AB".repeat(32)
        );
        let topic = parse(&uri).unwrap();
        assert_eq!(topic.hybrid_hash, Some([0xab; 32]));
        assert_eq!(topic.hints("xt").count(), 0);
        let append = |suffix: &str| parse(&format!("{uri}&xt=urn:btmh:{suffix}")).unwrap();
        assert_eq!(
            append(&format!("1220{}", "ab".repeat(32))).hybrid_hash,
            topic.hybrid_hash
        );
        for bad in [
            "1220".to_string(),
            format!("1220{}", "cc".repeat(32)),
            format!("1220{}", "00".repeat(32)),
            format!("1220{}", "ü".repeat(32)),
            format!("1220{}", "%2B1".repeat(32)),
        ] {
            let m = append(&bad);
            assert_eq!(m.hash, topic.hash);
            assert!(m.hybrid_hash.is_none());
        }
    }

    #[test]
    fn mixed_topics_and_ordered_hints() {
        let m = parse(&format!(
            "MAGNET:?xt=urn:btmh:1220&XT=UrN%3aBTIH%3A{BASE32}&xt=urn:btih:{HEX}\
            &tr=a%26b&t%72=secret&dn=one+%2B+two&x.path=a%2Fb&x.index=7&x.pe=host:1#ignored"
        ))
        .unwrap();
        assert_eq!(m.hash, std::array::from_fn(|i| i as u8));
        let single = format!("magnet:?xt=urn%3AbTiH%3A{}", BASE32.to_lowercase());
        assert_eq!(parse(&single).unwrap().hash, m.hash);
        assert_eq!(m.hints("tr").collect::<Vec<_>>(), ["a&b", "secret"]);
        for (key, value) in [
            ("dn", "one + two"),
            ("x.path", "a/b"),
            ("x.index", "7"),
            ("x.pe", "host:1"),
        ] {
            assert_eq!(m.hints(key).next(), Some(value));
        }
        assert_eq!(format!("{m:?}"), "Magnet([redacted])");
    }

    #[test]
    fn rejects_bad_topics_escapes_and_oversize_input() {
        let valid = format!("magnet:?xt=urn:btih:{HEX}");
        for suffix in [
            "&tr=secret%",
            "&dn=%0x",
            "&%ff=x",
            "&xt=urn:btih:bad",
            "&xt=urn:btih:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "&xt=urn:btih:BAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
        ] {
            let err = parse(&format!("{valid}{suffix}")).unwrap_err();
            assert!(!err.to_string().contains("secret"));
        }
        assert!(parse("magnet:?xt=urn:btmh:1220").is_err());
        assert!(parse(&format!("http:?xt=urn:btih:{HEX}")).is_err());
        assert!(parse(&format!("{valid}&dn={}", "x".repeat(MAX_BYTES))).is_err());
        assert!(parse(&format!("{valid}{}", "&tr=x".repeat(MAX_FIELDS))).is_err());
    }
}
