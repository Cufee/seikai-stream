//! Optional, local-only inspection of discovery hints. Tracker URLs may
//! carry credentials. Keep them out of peer metadata, debug logs and events.
use crate::{bencode, invalid, magnet, MAX_INFO};
use std::{io, str};

pub const MAX_HINTS: usize = 64 << 10;

/// Original BEP 12 tiers, or one tier of magnet tr values in input order.
/// This does not validate the torrent payload or authorize any endpoint.
/// Apply the host's tracker and network policy before making a connection.
pub fn tracker_tiers(source: &[u8]) -> io::Result<Vec<Vec<String>>> {
    let mut tiers = Vec::new();
    let mut remaining = MAX_HINTS;
    let mut count = 0;
    let mut add = |tier: &mut Vec<String>, raw: &[u8]| -> io::Result<()> {
        let url = str::from_utf8(raw).map_err(|_| invalid("invalid tracker hint"))?;
        if !(1..=8192).contains(&url.len())
            || url.chars().any(|c| c.is_control() || c.is_whitespace())
            || url.len() + 2 > remaining
            || count >= 256
        {
            return Err(invalid("invalid or oversized tracker hints"));
        }
        remaining -= url.len() + 2;
        count += 1;
        tier.push(url.to_owned());
        Ok(())
    };
    if source.first() != Some(&b'd') {
        let text = str::from_utf8(source).map_err(|_| invalid("invalid magnet"))?;
        let magnet = magnet::parse(text)?;
        let mut tier = Vec::new();
        for hint in magnet.hints("tr") {
            add(&mut tier, hint.as_bytes())?;
        }
        if !tier.is_empty() {
            tiers.push(tier);
        }
        return Ok(tiers);
    }
    if source.len() > 2 * MAX_INFO {
        return Err(invalid("torrent too large"));
    }
    let root = bencode::parse(source)?;
    if !root.get(b"info").is_some_and(bencode::Value::is_dict) {
        return Err(invalid("missing info"));
    }
    let malformed = || invalid("invalid tracker list");
    if let Some(list) = root.get(b"announce-list") {
        // BEP 12 overrides the legacy announce URL. Never substitute a
        // different URL if the caller encounters an invalid tier.
        for entry in list.list().ok_or_else(malformed)? {
            let mut tier = Vec::new();
            for url in entry.list().ok_or_else(malformed)? {
                add(&mut tier, url.bytes().ok_or_else(malformed)?)?;
            }
            if !tier.is_empty() {
                tiers.push(tier);
            }
        }
    } else if let Some(url) = root.get(b"announce") {
        let mut tier = Vec::new();
        add(&mut tier, url.bytes().ok_or_else(malformed)?)?;
        tiers.push(tier);
    }
    Ok(tiers)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracker_tiers_override_legacy_announce_and_preserve_order() {
        let src = b"d8:announce3:old13:announce-listll7:udp://a7:udp://bel8:http://cee4:infodee";
        assert_eq!(
            tracker_tiers(src).unwrap(),
            [vec!["udp://a", "udp://b"], vec!["http://c"]]
        );
        assert_eq!(
            tracker_tiers(b"d8:announce7:udp://a4:infodee").unwrap(),
            [vec!["udp://a"]]
        );
        assert!(tracker_tiers(b"d4:infodee").unwrap().is_empty());
        assert!(tracker_tiers(b"d8:announce3:old13:announce-listi0e4:infodee").is_err());
    }

    #[test]
    fn tracker_hints_reject_injected_tiers_and_excessive_input() {
        let topic = "magnet:?xt=urn:btih:AAAQEAYEAUDAOCAJBIFQYDIOB4IBCEQT";
        for bad in ["%0A", "%0D", "%00", "%20"] {
            let uri = format!("{topic}&tr=udp://a{bad}https://b");
            assert!(tracker_tiers(uri.as_bytes()).is_err());
        }
        let uri = format!("{topic}&tr={}", "a".repeat(8193));
        assert!(tracker_tiers(uri.as_bytes()).is_err());
        let uri = format!("{topic}&tr=http%3A%2F%2Fa%3Fx%3D1%26y%3D2&tr=udp://b");
        assert_eq!(
            tracker_tiers(uri.as_bytes()).unwrap(),
            [vec!["http://a?x=1&y=2", "udp://b"]]
        );
    }
}
