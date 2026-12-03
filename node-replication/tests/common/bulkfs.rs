#![allow(dead_code)]

use std::collections::{BTreeMap, VecDeque};
use std::hash::{Hash, Hasher};

use node_replication::bulk_nr::{lines_for, BulkReader, Dispatch};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Op {
    Write { ino: u32, off: u64, seed: u64 },
    Truncate { ino: u32, size: u64 },
    Touch { ino: u32 },
    Unlink { ino: u32 },
}

#[derive(Clone, Copy, Debug)]
pub enum Read {
    Data { ino: u32, off: u64, len: u64 },
    Stat { ino: u32 },
    Hash,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Resp {
    Size(u64),
    Stat(Option<(u64, u64)>),
    Data(Vec<u8>),
    Hash(u64),
}

#[derive(Clone, Copy, Debug)]
struct Fill {
    off: u64,
    len: u64,
    line_start: usize,
    line_end: usize,
}

#[derive(Default, Clone, Debug)]
pub struct Inode {
    size: u64,
    mtime: u64,
    bytes: Vec<u8>,
    pending: VecDeque<Fill>,
}

#[derive(Default, Debug)]
pub struct Fs {
    inodes: BTreeMap<u32, Inode>,
    clock: u64,
}

pub fn gen_data(seed: u64, len: usize) -> Vec<u8> {
    let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let words: Vec<u64> = (0..(len + 7) / 8)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        })
        .collect();
    let bytes = unsafe {
        std::slice::from_raw_parts(words.as_ptr() as *const u8, words.len() * 8)
    };
    bytes[..len].to_vec()
}

fn overlaps(f: &Fill, off: u64, len: u64) -> bool {
    f.off < off + len && off < f.off + f.len
}

impl Fs {
    fn apply(&mut self, op: Op, bytes: usize, line_start: usize) -> Resp {
        self.clock += 1;
        let now = self.clock;
        match op {
            Op::Write { ino, off, .. } => {
                let i = self.inodes.entry(ino).or_default();
                i.mtime = now;
                let end = off + bytes as u64;
                if end > i.size {
                    i.size = end;
                    i.bytes.resize(end as usize, 0);
                }
                if bytes > 0 {
                    i.pending.push_back(Fill {
                        off,
                        len: bytes as u64,
                        line_start,
                        line_end: line_start + lines_for(bytes),
                    });
                }
                Resp::Size(i.size)
            }
            Op::Truncate { ino, size } => {
                let i = self.inodes.entry(ino).or_default();
                i.mtime = now;
                i.size = size;
                i.bytes.resize(size as usize, 0);
                i.pending.retain(|f| f.off < size);
                for f in i.pending.iter_mut() {
                    f.len = core::cmp::min(f.len, size - f.off);
                }
                Resp::Size(size)
            }
            Op::Touch { ino } => {
                let i = self.inodes.entry(ino).or_default();
                i.mtime = now;
                Resp::Size(i.size)
            }
            Op::Unlink { ino } => {
                self.inodes.remove(&ino);
                Resp::Size(0)
            }
        }
    }

    pub fn apply_direct(&mut self, op: Op, bytes: usize) -> Resp {
        let r = self.apply(op, bytes, 0);
        if let Op::Write { ino, off, seed } = op {
            if bytes > 0 {
                let i = self.inodes.get_mut(&ino).unwrap();
                i.pending.pop_back().unwrap();
                assert!(i.pending.is_empty());
                let o = off as usize;
                i.bytes[o..o + bytes].copy_from_slice(&gen_data(seed, bytes));
            }
        }
        r
    }

    pub fn read(&self, r: Read) -> Resp {
        match r {
            Read::Data { ino, off, len } => match self.inodes.get(&ino) {
                None => Resp::Data(Vec::new()),
                Some(i) => {
                    let s = core::cmp::min(off, i.size) as usize;
                    let e = core::cmp::min(off + len, i.size) as usize;
                    Resp::Data(i.bytes[s..e].to_vec())
                }
            },
            Read::Stat { ino } => {
                Resp::Stat(self.inodes.get(&ino).map(|i| (i.size, i.mtime)))
            }
            Read::Hash => Resp::Hash(self.hash()),
        }
    }

    pub fn hash(&self) -> u64 {
        let mut h = std::collections::hash_map::DefaultHasher::new();
        self.clock.hash(&mut h);
        for (ino, i) in self.inodes.iter() {
            assert!(i.pending.is_empty());
            (ino, i.size, i.mtime, &i.bytes).hash(&mut h);
        }
        h.finish()
    }

    fn needs(&self, r: &Read) -> Option<usize> {
        match *r {
            Read::Data { ino, off, len } => {
                self.inodes.get(&ino).and_then(|i| {
                    i.pending
                        .iter()
                        .filter(|f| overlaps(f, off, len))
                        .map(|f| f.line_end)
                        .max()
                })
            }
            Read::Stat { .. } => None,
            Read::Hash => self
                .inodes
                .values()
                .flat_map(|i| i.pending.iter().map(|f| f.line_end))
                .max(),
        }
    }

    fn drain(&mut self, dcommit: usize, ring: &BulkReader) {
        for i in self.inodes.values_mut() {
            while let Some(f) = i.pending.front().copied() {
                if f.line_end > dcommit {
                    break;
                }
                i.pending.pop_front();
                let (o, l) = (f.off as usize, f.len as usize);
                ring.read(f.line_start, l, &mut i.bytes[o..o + l]);
            }
        }
    }
}

impl Dispatch for Fs {
    type ReadOperation<'a> = Read;
    type WriteOperation = Op;
    type Response = Resp;

    fn dispatch(&self, op: Read) -> Resp {
        self.read(op)
    }

    fn dispatch_mut(
        &mut self,
        op: Op,
        bytes: usize,
        line_start: usize,
    ) -> Resp {
        self.apply(op, bytes, line_start)
    }

    fn bulk_drain(&mut self, dcommit: usize, ring: &BulkReader) {
        self.drain(dcommit, ring)
    }

    fn read_needs(&self, op: &Read) -> Option<usize> {
        self.needs(op)
    }
}
