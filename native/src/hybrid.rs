//! Authenticate BEP 52 file and piece roots for the v1 wire layout.
use crate::{
    bencode::{self, Value},
    Metadata, BLOCK, MAX_INFO,
};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, io, sync::OnceLock};

type Hash = [u8; 32];

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Leaves {
    pub root: Hash,
    pub index: u32,
    pub count: usize,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct Layer {
    pub root: Hash,
    pub base: u32,
    pub index: u32,
    pub count: usize,
    pub proof_layers: u32,
}

impl Layer {
    pub(crate) fn hash_count(&self) -> usize {
        // Internal nodes of the requested group need no proof hashes.
        self.count + (self.proof_layers + 1 - self.count.ilog2()) as usize
    }
}

pub(crate) struct Hybrid {
    piece_length: usize,
    files: Vec<File>,
    roots: Vec<OnceLock<Hash>>,
}

#[derive(PartialEq, Eq)]
struct File {
    first: usize,
    length: u64,
    root: Hash,
}

struct Piece {
    root: Hash,
    leaves: Leaves,
    data: usize,
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid hybrid torrent")
}

fn parent(left: Hash, right: Hash) -> Hash {
    Sha256::new()
        .chain_update(left)
        .chain_update(right)
        .finalize()
        .into()
}

// Missing leaves are all-zero hashes. Missing subtrees must be folded
// to the requested height, including below the piece layer.
fn padding(height: u32) -> Hash {
    (0..height).fold([0; 32], |h, _| parent(h, h))
}

fn hash_at(data: &[u8], index: usize) -> Hash {
    data[index * 32..][..32].try_into().unwrap()
}

// All widths are powers of two bounded by MAX_PIECES.next_power_of_two().
// Fold directly from the source with logarithmic stack and no scratch buffer.
fn merkle(width: usize, leaf: impl Fn(usize) -> Hash) -> Hash {
    fn subtree(start: usize, width: usize, leaf: &impl Fn(usize) -> Hash) -> Hash {
        if width == 1 {
            return leaf(start);
        }
        let half = width / 2;
        parent(
            subtree(start, half, leaf),
            subtree(start + half, half, leaf),
        )
    }
    subtree(0, width, &leaf)
}

fn attributes(file: &Value<'_>, allow_pad: bool) -> io::Result<()> {
    if file.get(b"symlink path").is_some() {
        return Err(invalid());
    }
    if let Some(attr) = file.get(b"attr") {
        let flags = attr.bytes().ok_or_else(invalid)?;
        if flags.contains(&b'l') || (!allow_pad && flags.contains(&b'p')) {
            return Err(invalid());
        }
    }
    Ok(())
}

// The v1 parser prefers UTF-8 aliases. Reject disagreement with the actual
// v1 names before comparing its parsed paths to the v2 tree.
fn check_v1(meta: &Metadata, info: &Value<'_>) -> io::Result<()> {
    let span = meta.piece_length as u64;
    attributes(info, false)?;
    if info.get(b"name").and_then(Value::bytes) != Some(meta.name.as_bytes()) {
        return Err(invalid());
    }
    if let Some(files) = info.get(b"files").and_then(Value::list) {
        for file in files {
            attributes(file, true)?;
            if let Some(alias) = file.get(b"path.utf-8") {
                if file.get(b"path").map(|path| path.raw) != Some(alias.raw) {
                    return Err(invalid());
                }
            }
        }
    }
    for pad in meta.files.iter().filter(|file| file.padding) {
        if pad.length == 0 || pad.length >= span || (pad.offset + pad.length) % span != 0 {
            return Err(invalid());
        }
    }

    Ok(())
}

fn walk(
    node: &Value<'_>,
    path: &mut Vec<u8>,
    visit: &mut impl FnMut(&[u8], &Value<'_>) -> io::Result<()>,
) -> io::Result<()> {
    let entries = node.dict().ok_or_else(invalid)?;
    if let Some(file) = node.get(b"") {
        if entries.len() != 1 || path.is_empty() {
            return Err(invalid());
        }
        return visit(path, file);
    }
    // BTreeMap sorts keys. Their borrowed value spans must also be in wire order.
    if entries.is_empty() || !entries.values().map(|v| v.raw.as_ptr()).is_sorted() {
        return Err(invalid());
    }
    let prefix = path.len();
    for (part, child) in entries {
        // Other invalid components are excluded by exact comparison with the
        // parsed v1 path. A slash could disguise a different number of levels.
        if part.contains(&b'/') {
            return Err(invalid());
        }
        if prefix != 0 {
            path.push(b'/');
        }
        path.extend_from_slice(part);
        walk(child, path, visit)?;
        path.truncate(prefix);
    }
    Ok(())
}

impl Hybrid {
    pub(crate) fn new(meta: &Metadata, torrent: &[u8], pin: &Hash) -> io::Result<Self> {
        if torrent.len() > 2 * MAX_INFO {
            return Err(invalid());
        }
        let torrent = bencode::parse(torrent)?;
        let info = torrent.get(b"info").ok_or_else(invalid)?;
        let layers = torrent.get(b"piece layers").ok_or_else(invalid)?;
        Self::decode(meta, pin, info, Some(layers))
    }

    pub(crate) fn from_info(meta: &Metadata, pin: &Hash) -> io::Result<Self> {
        Self::decode(meta, pin, &bencode::parse(&meta.info)?, None)
    }

    fn decode(
        meta: &Metadata,
        pin: &Hash,
        info: &Value<'_>,
        layers: Option<&Value<'_>>,
    ) -> io::Result<Self> {
        let span = meta.piece_length;
        if info.raw != meta.info
            || Hash::from(Sha256::digest(info.raw)) != *pin
            || info.get(b"meta version").and_then(Value::int) != Some(2)
            || span < BLOCK
            || !span.is_power_of_two()
        {
            return Err(invalid());
        }
        check_v1(meta, info)?;
        let tree = info.get(b"file tree").ok_or_else(invalid)?;
        let layers = layers.map(|v| v.dict().ok_or_else(invalid)).transpose()?;
        let mut used = BTreeSet::new();
        let mut files = Vec::new();
        let mut roots = Vec::with_capacity(meta.pieces.len());
        let mut real = meta.files.iter().filter(|file| !file.padding);
        let pad = padding((span / BLOCK).ilog2());
        walk(tree, &mut Vec::new(), &mut |path, props| {
            let file = real.next().ok_or_else(invalid)?;
            attributes(props, false)?;
            if file.name.as_bytes() != path
                || props.get(b"length").and_then(Value::int) != Some(file.length as i64)
            {
                return Err(invalid());
            }
            let digest = props.get(b"pieces root");
            if file.length == 0 {
                return if digest.is_none() {
                    Ok(())
                } else {
                    Err(invalid())
                };
            }
            let first = roots.len();
            if file.offset != first as u64 * span as u64 {
                return Err(invalid());
            }
            let root: Hash = digest
                .and_then(Value::bytes)
                .and_then(|s| s.try_into().ok())
                .ok_or_else(invalid)?;
            files.push(File {
                first,
                length: file.length,
                root,
            });
            let count = file.length.div_ceil(span as u64) as usize;
            if count == 1 {
                roots.push(OnceLock::from(root));
            } else if let Some(layers) = layers {
                let layer = layers
                    .get(root.as_slice())
                    .and_then(Value::bytes)
                    .filter(|s| s.len() == count * 32)
                    .ok_or_else(invalid)?;
                if merkle(count.next_power_of_two(), |i| {
                    if i < count {
                        hash_at(layer, i)
                    } else {
                        pad
                    }
                }) != root
                {
                    return Err(invalid());
                }
                roots.extend((0..count).map(|i| OnceLock::from(hash_at(layer, i))));
                used.insert(root);
            } else {
                roots.resize_with(first + count, OnceLock::new);
            }
            Ok(())
        })?;
        if real.next().is_some()
            || roots.len() != meta.pieces.len()
            || layers.is_some_and(|dict| used.len() != dict.len())
        {
            return Err(invalid());
        }
        Ok(Self {
            piece_length: span,
            files,
            roots,
        })
    }

    fn file(&self, piece: usize) -> &File {
        &self.files[self.files.partition_point(|file| file.first <= piece) - 1]
    }

    fn query(&self, piece: usize) -> Option<(&File, Layer)> {
        self.roots.get(piece)?;
        let file = self.file(piece);
        let pieces = file.length.div_ceil(self.piece_length as u64) as usize;
        if pieces <= 1 {
            return None;
        }
        let width = pieces.next_power_of_two();
        let count = width.min(64);
        let query = Layer {
            root: file.root,
            base: (self.piece_length / BLOCK).ilog2(),
            index: ((piece - file.first) / count * count) as u32,
            count,
            proof_layers: width.ilog2() - 1,
        };
        Some((file, query))
    }

    pub(crate) fn layer(&self, piece: usize) -> Option<Layer> {
        if self.roots.get(piece)?.get().is_some() {
            return None;
        }
        Some(self.query(piece)?.1)
    }

    pub(crate) fn install_layer(&self, piece: usize, query: Layer, data: &[u8]) -> bool {
        // Recompute even when another source already supplied the group.
        let Some((file, expected)) = self.query(piece) else {
            return false;
        };
        if expected != query || data.len() != query.hash_count() * 32 {
            return false;
        }
        let pieces = file.length.div_ceil(self.piece_length as u64) as usize;
        let start = query.index as usize;
        let real = query.count.min(pieces - start);
        let pad = padding(query.base);
        if (real..query.count).any(|i| hash_at(data, i) != pad) {
            return false;
        }
        let mut root = merkle(query.count, |i| hash_at(data, i));
        let mut width = query.count;
        for i in query.count..query.hash_count() {
            let sibling = hash_at(data, i);
            let sibling_start = ((start / width) ^ 1) * width;
            if sibling_start >= pieces && sibling != padding(query.base + width.ilog2()) {
                return false;
            }
            root = if sibling_start < start {
                parent(sibling, root)
            } else {
                parent(root, sibling)
            };
            width *= 2;
        }
        if root != file.root {
            return false;
        }
        // Only publish authenticated roots. Each cell transitions once and
        // concurrent peer or provider results must agree with that value.
        (0..real).all(|i| {
            let hash = hash_at(data, i);
            self.roots[file.first + start + i].get_or_init(|| hash) == &hash
        })
    }

    pub(crate) fn merge(&self, complete: &Self) -> io::Result<()> {
        if self.piece_length != complete.piece_length
            || self.files != complete.files
            || self.roots.len() != complete.roots.len()
            || complete.roots.iter().any(|r| r.get().is_none())
        {
            return Err(invalid());
        }
        for (cell, source) in self.roots.iter().zip(&complete.roots) {
            let root = source.get().ok_or_else(invalid)?;
            if cell.get_or_init(|| *root) != root {
                return Err(invalid());
            }
        }
        Ok(())
    }

    // A magnet already authenticates the file geometry. This is enough
    // to request a page, never enough to accept it or its media bytes.
    fn coordinates(&self, piece: usize) -> Option<(Leaves, usize)> {
        self.roots.get(piece)?;
        let file = self.file(piece);
        let span = self.piece_length as u64;
        let relative = (piece - file.first) as u64 * span;
        let data = (file.length - relative).min(span) as usize;
        // Only a single-piece file can have a shallower tree. Even the
        // shortest final piece of a larger file stays at the piece layer.
        let count = file
            .length
            .min(span)
            .div_ceil(BLOCK as u64)
            .next_power_of_two() as usize;
        let leaves = Leaves {
            root: file.root,
            index: u32::try_from(relative / BLOCK as u64).ok()?,
            count,
        };
        Some((leaves, data))
    }

    fn piece(&self, piece: usize) -> Option<Piece> {
        let root = *self.roots.get(piece)?.get()?;
        let (leaves, data) = self.coordinates(piece)?;
        Some(Piece { root, leaves, data })
    }

    // File ranges exclude padding. V2 hashes cover only the actual file
    // bytes, so neither peers nor the cache need to supply the v1 pad file.
    pub(crate) fn data_length(&self, start: u64, limit: usize) -> usize {
        let span = self.piece_length as u64;
        let index = (start / span) as usize;
        let file = self.file(index);
        let end = file.first as u64 * span + file.length;
        (end - start).min(limit as u64) as usize
    }

    pub(crate) fn leaves(&self, piece: usize) -> Option<Leaves> {
        let (leaves, _) = self.coordinates(piece)?;
        (leaves.count > 1).then_some(leaves)
    }

    pub(crate) fn valid_page(&self, piece: usize, hashes: &[u8]) -> bool {
        let Some(p) = self.piece(piece) else {
            return false;
        };
        let count = p.leaves.count;
        count > 1
            && hashes.len() == count * 32
            && hashes[p.data.div_ceil(BLOCK) * 32..]
                .iter()
                .all(|&b| b == 0)
            && merkle(count, |i| hash_at(hashes, i)) == p.root
    }

    /// For a multi-leaf piece the caller must retain the page checked by valid_page.
    pub(crate) fn verify_block(
        &self,
        piece: usize,
        slot: usize,
        bytes: &[u8],
        hashes: &[u8],
    ) -> bool {
        let Some(p) = self.piece(piece) else {
            return false;
        };
        if slot >= p.data.div_ceil(BLOCK) || bytes.len() != BLOCK.min(p.data - slot * BLOCK) {
            return false;
        }
        let expected = if p.leaves.count == 1 {
            &p.root[..]
        } else if hashes.len() == p.leaves.count * 32 {
            &hashes[slot * 32..][..32]
        } else {
            return false;
        };
        &Sha256::digest(bytes)[..] == expected
    }

    pub(crate) fn verify_piece(&self, piece: usize, bytes: &[u8]) -> bool {
        let Some(p) = self.piece(piece) else {
            return false;
        };
        if bytes.len() != p.data {
            return false;
        }
        merkle(p.leaves.count, |slot| {
            let start = slot * BLOCK;
            if start >= p.data {
                [0; 32]
            } else {
                Sha256::digest(&bytes[start..(start + BLOCK).min(p.data)]).into()
            }
        }) == p.root
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hash(bytes: &[u8]) -> Hash {
        Sha256::digest(bytes).into()
    }

    fn open(torrent: &[u8]) -> io::Result<Hybrid> {
        let meta = Metadata::from_torrent(torrent).unwrap();
        Hybrid::new(&meta, torrent, &hash(&meta.info))
    }

    fn replace(input: &[u8], from: &[u8], to: &[u8]) -> Vec<u8> {
        let offset = input.windows(from.len()).position(|s| s == from).unwrap();
        [&input[..offset], to, &input[offset + from.len()..]].concat()
    }

    #[test]
    fn three_piece_layer_and_partial_last_block() {
        // Known root for four blocks filled with 0, 1, 2, 3, then "abc".
        let root = [
            122, 161, 8, 25, 121, 44, 159, 93, 85, 127, 182, 179, 117, 234, 71, 119, 231, 149, 54,
            189, 206, 70, 127, 129, 188, 229, 128, 235, 120, 80, 141, 247,
        ];
        let first = [hash(&[0; BLOCK]), hash(&[1; BLOCK])].concat();
        let second = [hash(&[2; BLOCK]), hash(&[3; BLOCK])].concat();
        let last = [hash(b"abc"), [0; 32]].concat();
        let layer = [hash(&first), hash(&second), hash(&last)].concat();
        let torrent = [
            &b"d4:infod9:file treed1:ad0:d6:lengthi65539e11:pieces root32:"[..],
            &root,
            b"eee6:lengthi65539e12:meta versioni2e4:name1:a12:piece lengthi32768e6:pieces60:",
            &[0; 60],
            b"e12:piece layersd32:",
            &root,
            b"96:",
            &layer,
            b"ee",
        ]
        .concat();
        let hybrid = open(&torrent).unwrap();
        let leaves = hybrid.leaves(2).unwrap();
        assert_eq!(leaves.root, root);
        assert_eq!((leaves.index, leaves.count), (4, 2));
        assert!(hybrid.valid_page(0, &first));
        assert!(hybrid.valid_page(1, &second));
        assert!(hybrid.valid_page(2, &last));
        assert!(!hybrid.valid_page(1, &first));
        assert!(!hybrid.valid_page(2, &last[..32]));
        assert!(!hybrid.valid_page(2, &[hash(b"abc"), [1; 32]].concat()));
        assert!(hybrid.verify_block(2, 0, b"abc", &last));
        assert!(!hybrid.verify_block(2, 0, b"abd", &last));
        assert!(!hybrid.verify_block(2, 1, &[], &last));
        assert!(hybrid.verify_piece(0, &[[0; BLOCK], [1; BLOCK]].concat()));
        assert!(hybrid.verify_piece(2, b"abc"));
        assert!(!hybrid.verify_piece(2, b"abd"));
        assert!(!hybrid.verify_piece(2, b"abc\0"));
        assert!(!hybrid.verify_piece(usize::MAX, b""));

        let meta = Metadata::from_torrent(&torrent).unwrap();
        assert!(Hybrid::new(&meta, &torrent, &[0; 32]).is_err());
        assert!(Hybrid::from_info(&meta, &[0; 32]).is_err());
        let magnet = Hybrid::from_info(&meta, &hash(&meta.info)).unwrap();
        let query = magnet.layer(2).unwrap();
        assert_eq!(
            (query.base, query.index, query.count, query.proof_layers),
            (1, 0, 4, 1)
        );
        assert_eq!(query.hash_count(), 4);
        assert!(magnet.leaves(2) == Some(leaves));
        assert!(!magnet.valid_page(2, &last));
        assert!(!magnet.verify_piece(2, b"abc"));
        assert!(!magnet.verify_block(2, 0, b"abc", &last));
        let mut response = layer.clone();
        response.extend(hash(&[0; 64]));
        assert!(magnet.install_layer(2, query, &response));
        assert!(magnet.valid_page(2, &last));
        assert!(magnet.verify_piece(2, b"abc"));
        assert!(magnet.layer(0).is_none());
        assert!(open(&replace(&torrent, &layer, &[0; 96])).is_err());
        let layer_start = torrent.len() - 2 - layer.len() - 3;
        let truncated = [&torrent[..layer_start], b"64:", &layer[..64], b"ee"].concat();
        assert!(open(&truncated).is_err());
    }

    #[test]
    fn partial_group_with_two_siblings_and_late_provider() {
        // A 16 KiB piece is itself a leaf. Piece 129 belongs to the group
        // starting at 128, with a missing subtree on the right and 128
        // authenticated pieces on the left.
        let mut roots: Vec<_> = (0..129u8).map(|i| hash(&[i; BLOCK])).collect();
        roots.push(hash(b"x"));
        let length = 129 * BLOCK + 1;
        let hashes = roots.concat();
        roots.resize(256, [0; 32]);
        let left = merkle(128, |i| roots[i]);
        let tail = merkle(64, |i| roots[128 + i]);
        let missing = merkle(64, |_| [0; 32]);
        let root = parent(left, parent(tail, missing));
        let torrent = [
            format!("d4:infod9:file treed1:ad0:d6:lengthi{length}e11:pieces root32:").as_bytes(),
            &root,
            format!("eee6:lengthi{length}e12:meta versioni2e4:name1:a12:piece lengthi16384e6:pieces2600:").as_bytes(),
            &[0; 2600],
            b"e12:piece layersd32:",
            &root,
            b"4160:",
            &hashes,
            b"ee",
        ].concat();
        let meta = Metadata::from_torrent(&torrent).unwrap();
        let magnet = Hybrid::from_info(&meta, &hash(&meta.info)).unwrap();
        let query = magnet.layer(129).unwrap();
        assert_eq!(
            query,
            Layer {
                root,
                base: 0,
                index: 128,
                count: 64,
                proof_layers: 7
            }
        );
        assert_eq!(query.hash_count(), 66);
        assert_eq!(magnet.layer(128), Some(query));
        assert_eq!(magnet.layer(130), None);
        assert!(!magnet.verify_block(129, 0, b"x", &[]));

        let mut response = roots[128..192].to_vec();
        response.extend([missing, left]);
        let bytes = response.concat();
        assert!(!magnet.install_layer(127, query, &bytes));
        assert!(!magnet.install_layer(
            129,
            Layer {
                proof_layers: 6,
                ..query
            },
            &bytes
        ));
        assert!(!magnet.install_layer(129, query, &bytes[..65 * 32]));
        for index in [0, 2, 64, 65] {
            let mut corrupted = bytes.clone();
            corrupted[index * 32] ^= 1;
            assert!(!magnet.install_layer(129, query, &corrupted));
        }
        response.swap(64, 65);
        assert!(!magnet.install_layer(129, query, &response.concat()));
        assert_eq!(magnet.layer(128), Some(query));
        assert!(magnet.install_layer(129, query, &bytes));
        assert!(magnet.layer(128).is_none());
        assert!(magnet.leaves(129).is_none());
        assert!(magnet.verify_block(129, 0, b"x", &[]));
        assert!(magnet.verify_piece(129, b"x"));
        assert!(!magnet.verify_piece(0, &[0; BLOCK]));

        let pending = magnet.layer(0).unwrap();
        let provider = open(&torrent).unwrap();
        magnet.merge(&provider).unwrap();
        assert!(magnet.layer(0).is_none());
        assert!(magnet.verify_piece(0, &[0; BLOCK]));
        assert!(magnet.verify_piece(129, b"x"));
        let mut first = roots[..64].to_vec();
        first.extend([merkle(64, |i| roots[64 + i]), parent(tail, missing)]);
        assert!(magnet.install_layer(0, pending, &first.concat()));
        first.swap(0, 1);
        assert!(!magnet.install_layer(0, pending, &first.concat()));
        assert!(magnet.verify_piece(0, &[0; BLOCK]));
    }

    #[test]
    fn full_width_page_with_a_short_final_leaf() {
        // 1024 zero-filled blocks, one byte, then 1023 missing leaves.
        let root = [
            58, 162, 53, 98, 19, 31, 120, 104, 233, 215, 48, 199, 43, 154, 16, 14, 191, 152, 233,
            109, 26, 188, 164, 71, 209, 57, 193, 73, 73, 239, 70, 206,
        ];
        let torrent = [
            &b"d4:infod9:file treed1:ad0:d6:lengthi16777217e11:pieces root32:"[..],
            &root,
            b"eee6:lengthi16777217e12:meta versioni2e4:name1:a12:piece lengthi33554432e6:pieces20:",
            &[0; 20],
            b"e12:piece layersdee",
        ]
        .concat();
        let hybrid = open(&torrent).unwrap();
        let mut page = hash(&[0; BLOCK]).repeat(1024);
        page.extend(hash(b"x"));
        page.resize(2048 * 32, 0);
        assert_eq!(hybrid.leaves(0).unwrap().count, 2048);
        assert!(hybrid.valid_page(0, &page));
        assert!(hybrid.verify_block(0, 1024, b"x", &page));
        assert!(!hybrid.valid_page(0, &page[..512 * 32]));
        page[512 * 32] ^= 1;
        assert!(!hybrid.valid_page(0, &page));
    }

    fn padded() -> Vec<u8> {
        let root = hash(&[hash(&[2; BLOCK]), hash(b"xyz")].concat());
        [
            &b"d4:infod9:file treed1:ad0:d6:lengthi3e11:pieces root32:"[..],
            &hash(b"abc"),
            b"ee1:dd1:bd0:d6:lengthi16387e11:pieces root32:",
            &root,
            concat!(
                "eee1:zd0:d6:lengthi0eeee5:filesl",
                "d6:lengthi3e4:pathl1:aee",
                "d4:attr1:p6:lengthi65533e4:pathl4:.pad5:65533ee",
                "d6:lengthi16387e4:pathl1:d1:bee",
                "d4:attr1:p6:lengthi49149e4:pathl4:.pad5:49149ee",
                "d6:lengthi0e4:pathl1:zee",
                "e12:meta versioni2e4:name1:r12:piece lengthi65536e6:pieces40:"
            )
            .as_bytes(),
            &[0; 40],
            b"e12:piece layersdee",
        ]
        .concat()
    }

    #[test]
    fn file_lengths_exclude_padding_at_piece_and_block_granularity() {
        let meta = Metadata::from_torrent(&padded()).unwrap();
        let direct = Hybrid::from_info(&meta, &hash(&meta.info)).unwrap();
        assert!(direct.layer(0).is_none());
        assert!(direct.verify_piece(0, b"abc"));
        let hybrid = open(&padded()).unwrap();
        assert!(hybrid.leaves(0).is_none());
        assert_eq!(hybrid.data_length(0, BLOCK * 4), 3);
        assert!(hybrid.verify_block(0, 0, b"abc", &[]));
        assert!(hybrid.verify_piece(0, b"abc"));
        assert!(!hybrid.verify_piece(0, b"abc\0"));
        let leaves = hybrid.leaves(1).unwrap();
        assert_eq!((leaves.index, leaves.count), (0, 2));
        let page = [hash(&[2; BLOCK]), hash(b"xyz")].concat();
        let bytes = [&[2; BLOCK][..], b"xyz"].concat();
        assert_eq!(hybrid.data_length(65536, BLOCK * 4), BLOCK + 3);
        assert_eq!(hybrid.data_length(65536 + BLOCK as u64, BLOCK), 3);
        assert!(hybrid.valid_page(1, &page));
        assert!(hybrid.verify_piece(1, &bytes));
        assert!(hybrid.verify_block(1, 1, b"xyz", &page));
        assert!(!hybrid.verify_block(1, 1, b"xyz\0", &page));
        assert!(!hybrid.verify_block(1, 3, &[0; BLOCK], &page));
        assert!(!hybrid.verify_block(1, 3, &[1; BLOCK], &page));
        assert!(!hybrid.verify_block(1, usize::MAX, &[], &page));
    }

    #[test]
    fn reject_inconsistent_hybrid_metadata_even_with_a_matching_pin() {
        let torrent = padded();
        let cases: &[(&[u8], &[u8])] = &[
            (b"meta versioni2e", b"meta versioni3e"),
            (b"piece lengthi65536e", b"piece lengthi65537e"),
            (b"lengthi3e11:", b"lengthi4e11:"),
            (b"4:pathl1:a", b"4:pathl1:b"),
            (b"i65533e", b"i65532e"),
            (b"i49149e", b"i49148e"),
            (b"attr1:p", b"attr1:l"),
            (b"0:d6:length", b"0:d4:attr1:l6:length"),
            (b"0:d6:length", b"0:d4:attr1:p6:length"),
            (b"piece layersde", b"piece layersd1:x0:e"),
            (b"12:piece layersde", b""),
        ];
        for (from, to) in cases {
            assert!(open(&replace(&torrent, from, to)).is_err(), "{from:?}");
        }
        let slash = replace(&torrent, b"1:dd1:bd", b"3:d/bd");
        assert!(open(&replace(&slash, b"eee1:z", b"ee1:z")).is_err());
    }
}
