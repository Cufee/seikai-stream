//! Verification layouts for v1, publisher indexes and hybrid torrents.
//! Publisher indexes use ordinary BEP 3 peers. Pin the SHA-256 of the
//! index via an authenticated channel, never from the peer.
//!
//! SKI1 = magic | 20-byte v1 hash | SHA-256 for each 16 KiB data block.
//! SKI2 = magic | 20-byte v1 hash | SHA-256 for each piece's SKI1 hash list.
//! SKI2 pages contain the raw block hashes without a header. A page may
//! arrive before or during playback. Missing pages use v1 verification.
use crate::{hybrid::Hybrid, invalid, Metadata, BLOCK};
use sha1::{Digest, Sha1};
use sha2::Sha256;
use std::{
    collections::HashMap,
    io::{self, Read, Write},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

const FLAT: &[u8; 4] = b"SKI1";
const PAGED: &[u8; 4] = b"SKI2";
const HEADER: usize = 4 + 20;
pub const MAX_INDEX: usize = HEADER + (32 << 20);
pub const MAX_PAGE: usize = crate::MAX_PIECE / BLOCK * 32;

fn index_size(meta: &Metadata, paged: bool) -> io::Result<usize> {
    let n = if paged {
        meta.pieces.len() as u64
    } else {
        meta.length.div_ceil(BLOCK as u64)
    };
    if meta.piece_length % BLOCK != 0 {
        return Err(invalid("index needs block-aligned pieces"));
    }
    if n > ((MAX_INDEX - HEADER) / 32) as u64 {
        return Err(invalid("flat index exceeds 32 MiB, use paged output"));
    }
    Ok(HEADER + 32 * n as usize)
}

/// Run at the publisher on the original concatenated v1 data, including
/// padding. The returned pin authenticates the infohash and every block.
pub fn build_index(meta: &Metadata, source: impl Read) -> io::Result<(Vec<u8>, [u8; 32])> {
    build(meta, source, None)
}

/// Stream consecutive per-piece hash pages into a separate object. Only the
/// compact root and its trusted pin are required before the first request.
/// For piece i, fetch 32 * ceil(piece_bytes / BLOCK) bytes from the pages
/// object at offset i * (piece_length / BLOCK) * 32. Discard on error.
pub fn build_paged_index(
    meta: &Metadata,
    source: impl Read,
    mut pages: impl Write,
) -> io::Result<(Vec<u8>, [u8; 32])> {
    build(meta, source, Some(&mut pages))
}

fn build(
    meta: &Metadata,
    mut source: impl Read,
    mut pages: Option<&mut dyn Write>,
) -> io::Result<(Vec<u8>, [u8; 32])> {
    let mut bytes = Vec::with_capacity(index_size(meta, pages.is_some())?);
    bytes.extend_from_slice(if pages.is_some() { PAGED } else { FLAT });
    bytes.extend_from_slice(&meta.hash);
    let mut remaining = meta.length;
    let mut block = [0u8; BLOCK];
    let mut hashes = Vec::with_capacity(meta.piece_length / BLOCK * 32);
    for expected in &meta.pieces {
        hashes.clear();
        let mut piece = Sha1::new();
        let mut left = remaining.min(meta.piece_length as u64) as usize;
        remaining -= left as u64;
        while left > 0 {
            let n = left.min(BLOCK);
            source.read_exact(&mut block[..n])?;
            piece.update(&block[..n]);
            hashes.extend_from_slice(&Sha256::digest(&block[..n]));
            left -= n;
        }
        if piece.finalize()[..] != expected[..] {
            return Err(invalid("source does not match v1 piece hashes"));
        }
        if let Some(out) = pages.as_mut() {
            out.write_all(&hashes)?;
            bytes.extend_from_slice(&Sha256::digest(&hashes));
        } else {
            bytes.extend_from_slice(&hashes);
        }
    }
    if remaining != 0 || source.read(&mut block[..1])? != 0 {
        return Err(invalid("source length differs from torrent"));
    }
    let pin = Sha256::digest(&bytes).into();
    Ok((bytes, pin))
}

enum PageRoot {
    Publisher(Vec<u8>),
    Hybrid(Hybrid),
}

enum Verification {
    Classic,
    Flat(Vec<u8>),
    Paged {
        root: PageRoot,
        // Readers need the verification stride only. The peer worker owns
        // the actual hashes, allocating storage only for installed pages.
        pages: Vec<AtomicBool>,
    },
}

pub(crate) struct Layout {
    pub meta: Arc<Metadata>,
    mode: Verification,
}

impl Layout {
    pub fn classic(meta: Metadata) -> Self {
        Self {
            meta: Arc::new(meta),
            mode: Verification::Classic,
        }
    }

    pub fn hybrid(meta: Metadata, tree: Hybrid) -> Self {
        let mode = Verification::Paged {
            root: PageRoot::Hybrid(tree),
            pages: (0..meta.pieces.len())
                .map(|_| AtomicBool::new(false))
                .collect(),
        };
        Self {
            meta: Arc::new(meta),
            mode,
        }
    }

    pub fn tree(&self) -> Option<&Hybrid> {
        match &self.mode {
            Verification::Paged {
                root: PageRoot::Hybrid(tree),
                ..
            } => Some(tree),
            _ => None,
        }
    }

    pub fn indexed(meta: Arc<Metadata>, bytes: &[u8], pin: &[u8; 32]) -> io::Result<Self> {
        let paged = bytes.starts_with(PAGED);
        if (!paged && !bytes.starts_with(FLAT))
            || bytes.len() != index_size(&meta, paged)?
            || bytes[4..HEADER] != meta.hash
            || Sha256::digest(bytes)[..] != pin[..]
        {
            return Err(invalid("index does not match torrent and trusted pin"));
        }
        let hashes = bytes[HEADER..].to_vec();
        let mode = if paged {
            Verification::Paged {
                root: PageRoot::Publisher(hashes),
                pages: (0..meta.pieces.len())
                    .map(|_| AtomicBool::new(false))
                    .collect(),
            }
        } else {
            Verification::Flat(hashes)
        };
        Ok(Self { meta, mode })
    }

    pub fn has_index(&self) -> bool {
        !matches!(self.mode, Verification::Classic)
    }

    pub fn has_page(&self, piece: usize) -> bool {
        matches!(&self.mode, Verification::Paged { pages, .. }
            if pages.get(piece).is_some_and(|slot| slot.load(Ordering::Acquire)))
    }

    pub fn check_page(&self, piece: usize, bytes: &[u8]) -> io::Result<()> {
        let Verification::Paged {
            root: PageRoot::Publisher(root),
            pages,
        } = &self.mode
        else {
            return Err(invalid("missing paged index"));
        };
        if piece >= pages.len() {
            return Err(invalid("piece outside index"));
        }
        let n = self.piece_len(piece).div_ceil(BLOCK);
        if bytes.len() != n * 32 || Sha256::digest(bytes)[..] != root[piece * 32..piece * 32 + 32] {
            return Err(invalid("page does not match trusted index"));
        }
        Ok(())
    }

    // Only the worker can change verification units. It synchronizes the
    // matching cache and in-flight state before notifying blocked readers.
    pub fn set_active(&self, piece: usize, active: bool) {
        let Verification::Paged { pages, .. } = &self.mode else {
            unreachable!()
        };
        assert_ne!(pages[piece].swap(active, Ordering::AcqRel), active);
    }

    fn piece_len(&self, piece: usize) -> usize {
        let size = self.meta.piece_length as u64;
        size.min(self.meta.length - piece as u64 * size) as usize
    }

    fn stride(&self, pos: u64) -> u64 {
        let pl = self.meta.piece_length as u64;
        match &self.mode {
            Verification::Classic => pl,
            Verification::Flat(_) => BLOCK as u64,
            Verification::Paged { .. } if self.has_page((pos / pl) as usize) => BLOCK as u64,
            Verification::Paged { .. } => pl,
        }
    }

    pub fn start(&self, pos: u64) -> u64 {
        pos - pos % self.stride(pos)
    }

    pub fn length(&self, start: u64) -> usize {
        let limit = self.stride(start).min(self.meta.length - start) as usize;
        self.tree()
            .map_or(limit, |tree| tree.data_length(start, limit))
    }

    // A range may begin in an indexed page and cross a full-size v1 piece.
    pub fn fits(&self, pos: u64, length: u64, budget: usize) -> bool {
        let pl = self.meta.piece_length as u64;
        if length == 0 || budget as u64 >= pl || matches!(self.mode, Verification::Flat(_)) {
            return true;
        }
        (pos / pl..=(pos + length - 1) / pl).all(|i| self.length(i * pl) <= budget)
    }

    pub fn verify(&self, start: u64, bytes: &[u8], installed: &HashMap<usize, Box<[u8]>>) -> bool {
        let pl = self.meta.piece_length as u64;
        let piece = (start / pl) as usize;
        let proof = match &self.mode {
            Verification::Classic => None,
            Verification::Flat(hashes) => Some((&hashes[..], (start / BLOCK as u64) as usize)),
            Verification::Paged { root, .. } => {
                let slot = (start % pl) as usize / BLOCK;
                let page = installed.get(&piece);
                if page.is_some() != self.has_page(piece) {
                    return false;
                }
                match root {
                    PageRoot::Hybrid(tree) => {
                        return match page {
                            Some(hashes) => tree.verify_block(piece, slot, bytes, hashes),
                            None => tree.verify_piece(piece, bytes),
                        }
                    }
                    PageRoot::Publisher(_) => page.map(|hashes| (&hashes[..], slot)),
                }
            }
        };
        if let Some((hashes, slot)) = proof {
            Sha256::digest(bytes)[..] == hashes[slot * 32..slot * 32 + 32]
        } else {
            Sha1::digest(bytes)[..] == self.meta.pieces[piece]
        }
    }
}
