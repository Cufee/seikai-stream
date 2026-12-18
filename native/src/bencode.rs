//! Borrow byte strings and preserve encoded spans for info hashing.
use std::{collections::BTreeMap, io, str};

const MAX_DEPTH: usize = 64;
const MAX_NODES: usize = 131_072;

#[derive(Debug)]
pub(crate) struct Value<'a> {
    pub raw: &'a [u8],
    kind: Kind<'a>,
}

#[derive(Debug)]
enum Kind<'a> {
    Int(i64),
    Bytes(&'a [u8]),
    List(Vec<Value<'a>>),
    Dict(BTreeMap<&'a [u8], Value<'a>>),
}

impl<'a> Value<'a> {
    pub fn is_dict(&self) -> bool {
        matches!(self.kind, Kind::Dict(_))
    }

    pub fn dict(&self) -> Option<&BTreeMap<&'a [u8], Self>> {
        match &self.kind {
            Kind::Dict(entries) => Some(entries),
            _ => None,
        }
    }

    pub fn get(&self, key: &[u8]) -> Option<&Self> {
        self.dict()?.get(key)
    }

    pub fn int(&self) -> Option<i64> {
        match self.kind {
            Kind::Int(n) => Some(n),
            _ => None,
        }
    }

    pub fn bytes(&self) -> Option<&'a [u8]> {
        match self.kind {
            Kind::Bytes(s) => Some(s),
            _ => None,
        }
    }

    pub fn list(&self) -> Option<&[Self]> {
        match &self.kind {
            Kind::List(items) => Some(items),
            _ => None,
        }
    }
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid or oversized bencode")
}

pub(crate) fn parse(input: &[u8]) -> io::Result<Value<'_>> {
    let (value, consumed) = prefix(input)?;
    if consumed != input.len() {
        return Err(invalid());
    }
    Ok(value)
}

/// A BEP 9 data message appends raw piece bytes after its dictionary.
pub(crate) fn prefix(input: &[u8]) -> io::Result<(Value<'_>, usize)> {
    let value = Parser {
        rest: input,
        budget: MAX_NODES,
    }
    .value(0)?;
    let consumed = value.raw.len();
    Ok((value, consumed))
}

struct Parser<'a> {
    rest: &'a [u8],
    budget: usize,
}

impl<'a> Parser<'a> {
    fn take(&mut self, byte: u8) -> bool {
        if self.rest.first() != Some(&byte) {
            return false;
        }
        self.rest = &self.rest[1..];
        true
    }

    fn decimal(&mut self, delimiter: u8) -> io::Result<&'a str> {
        let n = self
            .rest
            .iter()
            .take(21)
            .position(|&b| b == delimiter)
            .ok_or_else(invalid)?;
        let (number, rest) = self.rest.split_at(n);
        self.rest = &rest[1..];
        let digits = number.strip_prefix(b"-").unwrap_or(number);
        if digits.is_empty()
            || !digits.iter().all(u8::is_ascii_digit)
            || (digits[0] == b'0' && number.len() > 1)
        {
            return Err(invalid());
        }
        str::from_utf8(number).map_err(|_| invalid())
    }

    fn string(&mut self) -> io::Result<&'a [u8]> {
        let n = self
            .decimal(b':')?
            .parse::<usize>()
            .map_err(|_| invalid())?;
        let (s, rest) = self.rest.split_at_checked(n).ok_or_else(invalid)?;
        self.rest = rest;
        Ok(s)
    }

    fn value(&mut self, depth: usize) -> io::Result<Value<'a>> {
        if depth > MAX_DEPTH || self.budget == 0 {
            return Err(invalid());
        }
        self.budget -= 1;
        let start = self.rest;
        let kind = if self.take(b'i') {
            Kind::Int(self.decimal(b'e')?.parse().map_err(|_| invalid())?)
        } else if self.take(b'l') {
            let mut items = Vec::new();
            while !self.take(b'e') {
                items.push(self.value(depth + 1)?);
            }
            Kind::List(items)
        } else if self.take(b'd') {
            let mut entries = BTreeMap::new();
            while !self.take(b'e') {
                let key = self.string()?;
                if entries.insert(key, self.value(depth + 1)?).is_some() {
                    return Err(invalid());
                }
            }
            Kind::Dict(entries)
        } else {
            Kind::Bytes(self.string()?)
        };
        Ok(Value {
            raw: &start[..start.len() - self.rest.len()],
            kind,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_suffix_and_unsorted_keys() {
        let input = b"d1:zi-9223372036854775808e1:a2:\xff\x00eDATA";
        let (value, consumed) = prefix(input).unwrap();
        assert!(value.is_dict());
        assert_eq!(value.get(b"z").unwrap().int(), Some(i64::MIN));
        assert_eq!(value.get(b"a").unwrap().bytes(), Some(&b"\xff\x00"[..]));
        assert_eq!(&input[consumed..], b"DATA");
        assert!(parse(input).is_err());
    }

    #[test]
    fn malformed_values() {
        for s in [
            "",
            "ie",
            "i+1e",
            "i-0e",
            "i01e",
            "i-01e",
            "i9223372036854775808e",
            "00:",
            "-1:a",
            "18446744073709551616:",
            "3:ab",
            "d1:ai1e1:ai2ee",
            "di1ei2ee",
            "l0:",
            "d1:a",
        ] {
            assert!(parse(s.as_bytes()).is_err(), "{s}");
        }
    }

    #[test]
    fn bounds() {
        let deep = format!("{}{}", "l".repeat(MAX_DEPTH + 2), "e".repeat(MAX_DEPTH + 2));
        assert!(parse(deep.as_bytes()).is_err());
        let wide = format!("l{}e", "0:".repeat(MAX_NODES));
        assert!(parse(wide.as_bytes()).is_err());
    }
}
