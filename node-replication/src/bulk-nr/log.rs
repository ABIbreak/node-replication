// Copyright © 2019-2022 VMware, Inc. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0 OR MIT

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::arch::x86_64::{_mm_mfence, _mm_sfence};
use core::cell::Cell;
use core::mem::{size_of, ManuallyDrop};
use core::ptr;
#[cfg(not(loom))]
use core::sync::atomic::{AtomicUsize, Ordering};

use crossbeam_utils::CachePadded;
#[cfg(loom)]
use loom::sync::atomic::{AtomicUsize, Ordering};

pub use crate::log::LogToken;
pub use crate::log::GC_FROM_HEAD;
pub use crate::log::MAX_REPLICAS_PER_LOG;
pub use crate::log::WARN_THRESHOLD;
pub use crate::log::{flush_cache_line, flush_object};

#[inline(always)]
fn relax() {
    core::hint::spin_loop();
    #[cfg(loom)]
    loom::thread::yield_now();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogOp<W> {
    pub op: W,
    pub bytes: usize,
}

#[derive(Clone, Copy)]
pub struct Entry<T: Copy> {
    pub(crate) operation: Option<T>,
    pub(crate) replica: usize,
}

impl<T: Copy> Default for Entry<T> {
    fn default() -> Self {
        Entry {
            operation: None,
            replica: 0,
        }
    }
}

pub type OpEntry<W> = CachePadded<Cell<Entry<LogOp<W>>>>;

#[repr(C)]
pub struct LogInner {
    pub(crate) head: CachePadded<AtomicUsize>,
    pub(crate) tail: CachePadded<AtomicUsize>,
    pub(crate) ctail: CachePadded<AtomicUsize>,
    pub(crate) commit_tail: CachePadded<AtomicUsize>,
    pub(crate) ltails: [CachePadded<AtomicUsize>; MAX_REPLICAS_PER_LOG],
    pub(crate) next: CachePadded<AtomicUsize>,
}

impl LogInner {
    pub fn new() -> Self {
        LogInner {
            head: CachePadded::new(AtomicUsize::new(0)),
            tail: CachePadded::new(AtomicUsize::new(0)),
            ctail: CachePadded::new(AtomicUsize::new(0)),
            commit_tail: CachePadded::new(AtomicUsize::new(0)),
            ltails: core::array::from_fn(|_| {
                CachePadded::new(AtomicUsize::new(0))
            }),
            next: CachePadded::new(AtomicUsize::new(1)),
        }
    }
}

impl Default for LogInner {
    fn default() -> Self {
        Self::new()
    }
}

pub struct Log<W: Copy> {
    inner: &'static LogInner,
    ops: ManuallyDrop<Box<[OpEntry<W>]>>,
}

unsafe impl<W: Copy + Send> Send for Log<W> {}
unsafe impl<W: Copy + Send> Sync for Log<W> {}

impl<W: Copy> core::fmt::Debug for Log<W> {
    fn fmt(&self, f: &mut core::fmt::Formatter) -> core::fmt::Result {
        f.debug_struct("Log").field("ops", &self.ops.len()).finish()
    }
}

fn round_entries(n: usize, min: usize) -> usize {
    core::cmp::max(n, min).next_power_of_two()
}

impl<W: Copy> Log<W> {
    pub const fn min_ops() -> usize {
        2 * GC_FROM_HEAD
    }

    pub const fn entry_size() -> usize {
        size_of::<OpEntry<W>>()
    }

    pub const fn inner_bytes() -> usize {
        size_of::<LogInner>()
    }

    pub const fn ops_bytes(n: usize) -> usize {
        n * size_of::<OpEntry<W>>()
    }

    pub fn new_heap(ops_entries: usize) -> Self {
        let n = round_entries(ops_entries, Self::min_ops());
        let mut ops = Vec::with_capacity(n);
        ops.resize_with(n, || CachePadded::new(Cell::new(Entry::default())));
        let inner: &'static LogInner = Box::leak(Box::new(LogInner::new()));
        Log {
            inner,
            ops: ManuallyDrop::new(ops.into_boxed_slice()),
        }
    }

    #[doc(hidden)]
    pub fn inner(&self) -> &'static LogInner {
        self.inner
    }

    pub fn ops_len(&self) -> usize {
        self.ops.len()
    }

    #[inline(always)]
    pub(crate) fn index(&self, logical: usize) -> usize {
        logical & (self.ops.len() - 1)
    }

    pub fn register(&self) -> Option<LogToken> {
        loop {
            let n = self.inner.next.load(Ordering::Acquire);
            if n > MAX_REPLICAS_PER_LOG {
                return None;
            }
            if self
                .inner
                .next
                .compare_exchange_weak(
                    n,
                    n + 1,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok()
            {
                return Some(LogToken(n));
            }
        }
    }

    pub fn registered(&self) -> usize {
        self.inner.next.load(Ordering::Acquire) - 1
    }

    pub fn head(&self) -> usize {
        self.inner.head.load(Ordering::Acquire)
    }

    pub fn tail(&self) -> usize {
        self.inner.tail.load(Ordering::Acquire)
    }

    pub fn commit_tail(&self) -> usize {
        self.inner.commit_tail.load(Ordering::Acquire)
    }

    pub fn ltail(&self, r: usize) -> usize {
        self.inner.ltails[r].load(Ordering::Acquire)
    }

    pub(crate) fn find_min_tail(&self) -> (usize, usize) {
        let n = self.registered();
        let mut best = (0, usize::MAX);
        for r in 0..n {
            let t = self.inner.ltails[r].load(Ordering::Acquire);
            if t < best.1 {
                best = (r, t);
            }
        }
        if best.1 == usize::MAX {
            (0, self.head())
        } else {
            best
        }
    }

    #[inline(always)]
    pub(crate) fn get_ctail(&self) -> usize {
        self.inner.ctail.load(Ordering::Acquire)
    }

    #[inline(always)]
    pub(crate) fn is_replica_synced_for_reads(
        &self,
        idx: &LogToken,
        ctail: usize,
    ) -> bool {
        self.inner.ltails[idx.0 - 1].load(Ordering::Acquire) >= ctail
    }

    #[doc(hidden)]
    pub fn append<F: FnMut(LogOp<W>, bool)>(
        &self,
        ops: &[LogOp<W>],
        idx: &LogToken,
        mut s: F,
    ) -> Result<Option<usize>, usize> {
        let nops = ops.len();
        if nops == 0 {
            return Ok(None);
        }
        assert!(nops <= GC_FROM_HEAD);
        let len = self.ops.len();
        let mut waitgc = 1;

        loop {
            let tail = self.inner.tail.load(Ordering::Acquire);
            let head = self.inner.head.load(Ordering::Acquire);

            if tail > head + len - GC_FROM_HEAD {
                if waitgc % WARN_THRESHOLD == 0 {
                    let (r, _) = self.find_min_tail();
                    warn!(
                        "append(ops.len()={}, {}) waits for gc on {}",
                        nops, idx.0, r
                    );
                    return Err(r);
                }
                waitgc += 1;
                self.exec(idx, &mut s);
                self.advance_head(idx, &mut s)?;
                relax();
                continue;
            }

            let advance = tail + nops > head + len - GC_FROM_HEAD;
            if self
                .inner
                .tail
                .compare_exchange_weak(
                    tail,
                    tail + nops,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_err()
            {
                continue;
            }

            for (i, op) in ops.iter().enumerate() {
                let e = self.ops[self.index(tail + i)].as_ptr();
                unsafe {
                    ptr::write(
                        e,
                        Entry {
                            operation: Some(*op),
                            replica: idx.0,
                        },
                    );
                    flush_object(e as *const Entry<LogOp<W>>);
                }
            }
            unsafe { _mm_sfence() };
            self.publish(tail, nops);

            return if advance {
                match self.advance_head(idx, &mut s) {
                    Ok(_) => Ok(None),
                    Err(r) => Ok(Some(r)),
                }
            } else {
                Ok(None)
            };
        }
    }

    #[doc(hidden)]
    pub fn exec<F: FnMut(LogOp<W>, bool)>(&self, idx: &LogToken, d: &mut F) {
        let me = idx.0 - 1;
        let ltail = self.inner.ltails[me].load(Ordering::Acquire);
        let gtail = self.inner.commit_tail.load(Ordering::Acquire);
        if ltail == gtail {
            return;
        }
        let h = self.inner.head.load(Ordering::Acquire);
        if ltail > gtail || ltail < h {
            panic!("Local tail not within the shared log!")
        }

        for i in ltail..gtail {
            let e = self.ops[self.index(i)].as_ptr();
            unsafe { flush_object(e as *const Entry<LogOp<W>>) };
        }
        unsafe { _mm_mfence() };

        for i in ltail..gtail {
            let e = self.ops[self.index(i)].as_ptr();
            let e = unsafe { ptr::read_volatile(e) };
            d(
                e.operation.expect("published entry without an op"),
                e.replica == idx.0,
            );
        }

        self.inner.ctail.fetch_max(gtail, Ordering::AcqRel);
        self.inner.ltails[me].store(gtail, Ordering::Release);
    }

    fn publish(&self, start: usize, n: usize) {
        if n == 0 {
            return;
        }
        let mut iteration: usize = 1;
        while self.inner.commit_tail.load(Ordering::Acquire) != start {
            if iteration % (WARN_THRESHOLD << 16) == 0 {
                warn!("publish(start={}, n={}) waiting...", start, n);
            }
            iteration += 1;
            relax();
        }
        self.inner.commit_tail.store(start + n, Ordering::Release);
    }

    fn advance_head<F: FnMut(LogOp<W>, bool)>(
        &self,
        idx: &LogToken,
        s: &mut F,
    ) -> Result<(), usize> {
        let len = self.ops.len();
        let mut iteration = 1;
        loop {
            let global_head = self.inner.head.load(Ordering::Acquire);
            let f = self.inner.tail.load(Ordering::Acquire);
            let (r, min) = self.find_min_tail();

            if min <= global_head {
                if iteration % WARN_THRESHOLD == 0 {
                    warn!("advance_head starving on replica {}", r);
                    return Err(r);
                }
                iteration += 1;
                self.exec(idx, s);
                relax();
                continue;
            }

            self.inner.head.fetch_max(min, Ordering::AcqRel);
            if f < min + len - GC_FROM_HEAD {
                return Ok(());
            }
            self.exec(idx, s);
        }
    }

    #[doc(hidden)]
    pub unsafe fn reset(&self) {
        let i = self.inner;
        for c in [&i.head, &i.tail, &i.ctail, &i.commit_tail] {
            c.store(0, Ordering::SeqCst);
        }
        i.next.store(1, Ordering::SeqCst);
        for r in 0..MAX_REPLICAS_PER_LOG {
            i.ltails[r].store(0, Ordering::SeqCst);
        }
        for e in self.ops.iter() {
            ptr::write(e.as_ptr(), Entry::default());
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    extern crate std;

    use super::*;
    use std::vec::Vec;

    type L = Log<u64>;

    fn op(v: u64, bytes: usize) -> LogOp<u64> {
        LogOp { op: v, bytes }
    }

    fn nop<W>(_o: LogOp<W>, _m: bool) {}

    #[test]
    fn entry_is_cache_padded() {
        assert_eq!(L::entry_size() % 128, 0);
    }

    #[test]
    fn append_publishes_in_order() {
        let l = L::new_heap(0);
        let t = l.register().unwrap();
        let ops = [op(1, 0), op(2, 100), op(3, 0)];
        assert!(l.append(&ops, &t, nop).is_ok());
        assert_eq!(l.tail(), 3);
        assert_eq!(l.commit_tail(), 3);
        let mut seen = Vec::new();
        l.exec(&t, &mut |o, m| seen.push((o, m)));
        assert_eq!(seen, [(ops[0], true), (ops[1], true), (ops[2], true)]);
        assert_eq!(l.ltail(0), 3);
    }

    #[test]
    fn lagging_replica_blocks_gc() {
        let l = L::new_heap(0);
        let a = l.register().unwrap();
        let _b = l.register().unwrap();
        let len = l.ops_len();
        let mut appended = 0;
        loop {
            match l.append(&[op(1, 0)], &a, nop) {
                Ok(_) => {
                    appended += 1;
                    l.exec(&a, &mut |_o, _m| {});
                }
                Err(r) => {
                    assert_eq!(r, 1);
                    break;
                }
            }
            assert!(appended <= len);
        }
        assert_eq!(l.head(), 0);
    }

    #[test]
    fn head_advances_across_wraps() {
        let l = L::new_heap(0);
        let a = l.register().unwrap();
        let b = l.register().unwrap();
        let len = l.ops_len();
        let mut last_head = 0;
        for k in 0..3 * len as u64 {
            l.append(&[op(k, 0)], &a, nop).unwrap();
            let mut n = 0;
            l.exec(&b, &mut |o, _m| {
                assert_eq!(o.op, k);
                n += 1;
            });
            assert_eq!(n, 1);
            l.exec(&a, &mut |_o, _m| {});
            assert!(l.head() >= last_head);
            last_head = l.head();
        }
        assert!(l.head() > len);
    }
}
