use super::{Demand, Layout};
use std::collections::{BTreeMap, BTreeSet, HashSet};

// All keys are absolute torrent offsets. Count only verified bytes and
// never extend a contiguous result across a hole or the selected file's EOF.
#[derive(Default)]
pub(crate) struct Cache {
    chunks: BTreeMap<u64, (u64, Vec<u8>)>,
    order: BTreeSet<(u64, u64)>,
    clock: u64,
    pub bytes: usize,
}

impl Cache {
    // Uploads may inspect already verified pieces, never extend their LRU age.
    pub fn recent(&self) -> impl Iterator<Item = u64> + '_ {
        self.order.iter().rev().map(|&(_, key)| key)
    }

    pub fn verified(&self, key: u64) -> Option<&[u8]> {
        self.chunks.get(&key).map(|(_, bytes)| bytes.as_slice())
    }

    pub fn contains(&self, start: u64) -> bool {
        self.chunks.contains_key(&start)
    }

    // A promoted piece can have sparse cached blocks, including a tail
    // without the first block. Keep its stride until the last one leaves.
    pub fn has_blocks(&self, start: u64, end: u64) -> bool {
        self.chunks.range(start..end).next().is_some()
    }

    pub fn insert(&mut self, start: u64, data: Vec<u8>) {
        self.clock += 1;
        self.bytes += data.len();
        self.order.insert((self.clock, start));
        let old = self.chunks.insert(start, (self.clock, data));
        debug_assert!(old.is_none());
    }

    // Retain a complete v1-verified piece when a block index arrives later.
    pub fn split(&mut self, start: u64) {
        if let Some((stamp, data)) = self.chunks.remove(&start) {
            self.order.remove(&(stamp, start));
            self.bytes -= data.len();
            for (i, block) in data.chunks(super::BLOCK).enumerate() {
                self.insert(start + (i * super::BLOCK) as u64, block.to_vec());
            }
        }
    }

    // Reserve space for in-flight data as well as verified cache. Limit
    // the entry count separately for torrents with pathological tiny pieces.
    pub fn reserve(&mut self, budget: usize, pinned: &HashSet<u64>) {
        while self.bytes > budget || self.chunks.len() > 16_384 {
            let Some(&(time, key)) = self.order.iter().find(|(_, key)| !pinned.contains(key))
            else {
                break;
            };
            self.order.remove(&(time, key));
            self.bytes -= self.chunks.remove(&key).unwrap().1.len();
        }
    }

    pub fn buffered(&self, layout: &Layout, mut pos: u64, end: u64) -> u64 {
        let start = pos;
        while pos < end {
            let key = layout.start(pos);
            if !self.contains(key) {
                break;
            }
            pos = (key + layout.length(key) as u64).min(end);
        }
        pos - start
    }

    // Intersect with the file on both sides. Two adjacent files can
    // share a verification unit even when neither starts on a block.
    pub fn covered(&self, layout: &Layout, start: u64, end: u64) -> u64 {
        self.chunks
            .range(layout.start(start)..end)
            .map(|(&key, (_, data))| (key + data.len() as u64).min(end) - key.max(start))
            .sum()
    }

    pub fn read(
        &mut self,
        layout: &Layout,
        d: Demand,
        capacity: usize,
        mut put: impl FnMut(usize, &[u8]),
    ) -> usize {
        let mut written = 0;
        let end = d.end.min(d.pos + capacity.min(1 << 20) as u64);
        let mut pos = d.pos;
        while pos < end {
            let key = layout.start(pos);
            let Some((stamp, data)) = self.chunks.get_mut(&key) else {
                break;
            };
            self.order.remove(&(*stamp, key));
            self.clock += 1;
            *stamp = self.clock;
            self.order.insert((*stamp, key));
            let offset = (pos - key) as usize;
            let n = (data.len() - offset).min((end - pos) as usize);
            put(written, &data[offset..offset + n]);
            written += n;
            pos += n as u64;
        }
        written
    }
}
