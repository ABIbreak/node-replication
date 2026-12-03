// Copyright © 2019-2022 VMware, Inc. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0 OR MIT

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::arch::x86_64::{_mm_mfence, _mm_sfence};
use core::cell::{Cell, UnsafeCell};
use core::mem::{align_of, size_of, ManuallyDrop};
use core::ptr;
#[cfg(not(loom))]
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use crossbeam_utils::CachePadded;
#[cfg(loom)]
use loom::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

pub use crate::log::LogToken;
pub use crate::log::GC_FROM_HEAD;
pub use crate::log::MAX_REPLICAS_PER_LOG;
pub use crate::log::WARN_THRESHOLD;
pub use crate::log::{flush_cache_line, flush_object};

pub const LINE: usize = 64;

#[cfg(not(loom))]
pub const DBATCH_MAX: usize = 16384;
#[cfg(loom)]
pub const DBATCH_MAX: usize = 4;

pub const NIL: usize = usize::MAX;

pub const INIT_MAGIC: usize = 0x6275_6c6b_6e72_0001;

#[inline(always)]
pub const fn lines_for(bytes: usize) -> usize {
    (bytes + LINE - 1) / LINE
}

pub fn monotonic_ns() -> usize {
    use nix::time::{clock_gettime, ClockId};
    let t = clock_gettime(ClockId::CLOCK_MONOTONIC).expect("monotonic clock");
    t.tv_sec() as usize * 1_000_000_000 + t.tv_nsec() as usize
}

#[inline(always)]
fn relax() {
    core::hint::spin_loop();
    #[cfg(loom)]
    loom::thread::yield_now();
}

#[repr(C, align(64))]
pub struct CacheLine(UnsafeCell<[u8; LINE]>);

unsafe impl Sync for CacheLine {}
unsafe impl Send for CacheLine {}

impl Default for CacheLine {
    fn default() -> Self {
        CacheLine(UnsafeCell::new([0; LINE]))
    }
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
pub struct QNode {
    next: AtomicUsize,
    locked: AtomicBool,
}

impl QNode {
    fn new() -> Self {
        QNode {
            next: AtomicUsize::new(NIL),
            locked: AtomicBool::new(false),
        }
    }
}

#[repr(C)]
pub struct LogInner {
    init_magic: CachePadded<AtomicUsize>,
    pub(crate) head: CachePadded<AtomicUsize>,
    pub(crate) tail: CachePadded<AtomicUsize>,
    pub(crate) ctail: CachePadded<AtomicUsize>,
    pub(crate) commit_tail: CachePadded<AtomicUsize>,
    pub(crate) ltails: [CachePadded<AtomicUsize>; MAX_REPLICAS_PER_LOG],
    pub(crate) next: CachePadded<AtomicUsize>,
    mcs_tail: CachePadded<AtomicUsize>,
    qnodes: [CachePadded<QNode>; MAX_REPLICAS_PER_LOG],
    pub(crate) dtail: CachePadded<AtomicUsize>,
    pub(crate) dhead: CachePadded<AtomicUsize>,
    pub(crate) dcommit: CachePadded<AtomicUsize>,
    pub(crate) dltails: [CachePadded<AtomicUsize>; MAX_REPLICAS_PER_LOG],
    heartbeats: [CachePadded<AtomicUsize>; MAX_REPLICAS_PER_LOG],
    dead: [CachePadded<AtomicBool>; MAX_REPLICAS_PER_LOG],
    hb_epoch: CachePadded<AtomicUsize>,
    hb_period: CachePadded<AtomicUsize>,
}

impl LogInner {
    pub fn new() -> Self {
        LogInner {
            init_magic: CachePadded::new(AtomicUsize::new(0)),
            head: CachePadded::new(AtomicUsize::new(0)),
            tail: CachePadded::new(AtomicUsize::new(0)),
            ctail: CachePadded::new(AtomicUsize::new(0)),
            commit_tail: CachePadded::new(AtomicUsize::new(0)),
            ltails: core::array::from_fn(|_| {
                CachePadded::new(AtomicUsize::new(0))
            }),
            next: CachePadded::new(AtomicUsize::new(1)),
            mcs_tail: CachePadded::new(AtomicUsize::new(NIL)),
            qnodes: core::array::from_fn(|_| CachePadded::new(QNode::new())),
            dtail: CachePadded::new(AtomicUsize::new(0)),
            dhead: CachePadded::new(AtomicUsize::new(0)),
            dcommit: CachePadded::new(AtomicUsize::new(0)),
            dltails: core::array::from_fn(|_| {
                CachePadded::new(AtomicUsize::new(0))
            }),
            heartbeats: core::array::from_fn(|_| {
                CachePadded::new(AtomicUsize::new(0))
            }),
            dead: core::array::from_fn(|_| {
                CachePadded::new(AtomicBool::new(false))
            }),
            hb_epoch: CachePadded::new(AtomicUsize::new(0)),
            hb_period: CachePadded::new(AtomicUsize::new(0)),
        }
    }

    pub fn registered(&self) -> usize {
        self.next.load(Ordering::Acquire) - 1
    }

    pub fn set_beat(&self, r: usize, k: usize) {
        self.heartbeats[r].store(k, Ordering::Release);
    }

    pub fn beats(&self, r: usize) -> usize {
        self.heartbeats[r].load(Ordering::Acquire)
    }

    pub fn mark_dead(&self, r: usize) -> bool {
        self.dead[r]
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    pub fn is_dead(&self, r: usize) -> bool {
        self.dead[r].load(Ordering::Acquire)
    }

    pub fn ltail(&self, r: usize) -> usize {
        self.ltails[r].load(Ordering::Acquire)
    }

    pub fn dltail(&self, r: usize) -> usize {
        self.dltails[r].load(Ordering::Acquire)
    }

    pub fn commit_tail(&self) -> usize {
        self.commit_tail.load(Ordering::Acquire)
    }

    pub fn is_sealed(&self) -> bool {
        self.hb_epoch.load(Ordering::Acquire) != 0
    }

    pub fn schedule(&self) -> Option<(usize, usize)> {
        let e = self.hb_epoch.load(Ordering::Acquire);
        if e == 0 {
            return None;
        }
        Some((e, self.hb_period.load(Ordering::Acquire)))
    }

    pub fn seal(&self, period_ns: usize) {
        assert!(period_ns > 0);
        let epoch = monotonic_ns() + period_ns;
        let prev = self.hb_period.swap(period_ns, Ordering::AcqRel);
        assert_eq!(prev, 0, "bulk_nr: log sealed twice");
        self.hb_epoch.store(epoch, Ordering::Release);
    }

    pub fn set_ready(&self) {
        self.init_magic.store(INIT_MAGIC, Ordering::Release);
    }

    pub fn is_ready(&self) -> bool {
        self.init_magic.load(Ordering::Acquire) == INIT_MAGIC
    }

    #[doc(hidden)]
    pub fn mcs_acquire(&self, me: usize) {
        let q = &self.qnodes[me];
        q.next.store(NIL, Ordering::Relaxed);
        q.locked.store(true, Ordering::Relaxed);
        let prev = self.mcs_tail.swap(me, Ordering::AcqRel);
        if prev != NIL {
            self.qnodes[prev].next.store(me, Ordering::Release);
            while q.locked.load(Ordering::Acquire) {
                relax();
            }
        }
    }

    #[doc(hidden)]
    pub fn mcs_release(&self, me: usize) {
        let q = &self.qnodes[me];
        let mut next = q.next.load(Ordering::Acquire);
        if next == NIL {
            if self
                .mcs_tail
                .compare_exchange(me, NIL, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return;
            }
            loop {
                next = q.next.load(Ordering::Acquire);
                if next != NIL {
                    break;
                }
                relax();
            }
        }
        self.qnodes[next].locked.store(false, Ordering::Release);
    }

    #[doc(hidden)]
    pub fn dcommit_advance(&self, line_start: usize, lines: usize) {
        if lines == 0 {
            return;
        }
        let mut iteration: usize = 1;
        while self.dcommit.load(Ordering::Acquire) != line_start {
            if iteration % (WARN_THRESHOLD << 20) == 0 {
                warn!(
                    "dcommit_advance(line_start={}, lines={}) waiting...",
                    line_start, lines
                );
            }
            iteration += 1;
            relax();
        }
        self.dcommit.store(line_start + lines, Ordering::Release);
    }

    #[doc(hidden)]
    pub fn dcommit(&self) -> usize {
        self.dcommit.load(Ordering::Acquire)
    }
}

impl Default for LogInner {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum AppendError {
    NoLogSpace(usize),
    NoDataSpace(usize),
}

pub struct Log<W: Copy> {
    inner: &'static LogInner,
    ops: ManuallyDrop<Box<[OpEntry<W>]>>,
    data: ManuallyDrop<Box<[CacheLine]>>,
}

unsafe impl<W: Copy + Send> Send for Log<W> {}
unsafe impl<W: Copy + Send> Sync for Log<W> {}

impl<W: Copy> core::fmt::Debug for Log<W> {
    fn fmt(&self, f: &mut core::fmt::Formatter) -> core::fmt::Result {
        f.debug_struct("Log")
            .field("ops", &self.ops.len())
            .field("data", &self.data.len())
            .finish()
    }
}

fn round_entries(n: usize, min: usize) -> usize {
    core::cmp::max(n, min).next_power_of_two()
}

impl<W: Copy> Log<W> {
    pub const fn min_ops() -> usize {
        2 * GC_FROM_HEAD
    }

    pub const fn min_data() -> usize {
        2 * DBATCH_MAX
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

    pub const fn data_bytes(n: usize) -> usize {
        n * LINE
    }

    pub fn new_heap(ops_entries: usize, data_lines: usize) -> Self {
        let n = round_entries(ops_entries, Self::min_ops());
        let d = round_entries(data_lines, Self::min_data());
        let mut ops = Vec::with_capacity(n);
        ops.resize_with(n, || CachePadded::new(Cell::new(Entry::default())));
        let mut data = Vec::with_capacity(d);
        data.resize_with(d, CacheLine::default);
        let inner: &'static LogInner = Box::leak(Box::new(LogInner::new()));
        inner.set_ready();
        Log {
            inner,
            ops: ManuallyDrop::new(ops.into_boxed_slice()),
            data: ManuallyDrop::new(data.into_boxed_slice()),
        }
    }

    fn check_raw(ops: *mut u8, ops_len: usize, data: *mut u8, data_len: usize) {
        assert_eq!(ops as usize % align_of::<OpEntry<W>>(), 0);
        assert_eq!(data as usize % align_of::<CacheLine>(), 0);
        assert!(ops_len.is_power_of_two() && ops_len >= Self::min_ops());
        assert!(data_len.is_power_of_two() && data_len >= Self::min_data());
    }

    #[cfg(not(loom))]
    pub unsafe fn init_raw(
        inner: *mut LogInner,
        ops: *mut u8,
        ops_len: usize,
        data: *mut u8,
        data_len: usize,
    ) {
        Self::check_raw(ops, ops_len, data, data_len);
        assert_eq!(inner as usize % align_of::<LogInner>(), 0);
        ptr::write(inner, LogInner::new());
        let e = ops as *mut OpEntry<W>;
        for i in 0..ops_len {
            ptr::write(e.add(i), CachePadded::new(Cell::new(Entry::default())));
        }
        ptr::write_bytes(data, 0, data_len * LINE);
        (*inner).set_ready();
    }

    #[cfg(not(loom))]
    pub unsafe fn from_raw(
        inner: *const LogInner,
        ops: *mut u8,
        ops_len: usize,
        data: *mut u8,
        data_len: usize,
    ) -> Self {
        Self::check_raw(ops, ops_len, data, data_len);
        assert_eq!(inner as usize % align_of::<LogInner>(), 0);
        let inner: &'static LogInner = &*inner;
        assert!(inner.is_ready());
        let ops =
            ptr::slice_from_raw_parts_mut(ops as *mut OpEntry<W>, ops_len);
        let data =
            ptr::slice_from_raw_parts_mut(data as *mut CacheLine, data_len);
        Log {
            inner,
            ops: ManuallyDrop::new(Box::from_raw(ops)),
            data: ManuallyDrop::new(Box::from_raw(data)),
        }
    }

    #[doc(hidden)]
    pub fn inner(&self) -> &'static LogInner {
        self.inner
    }

    pub fn ops_len(&self) -> usize {
        self.ops.len()
    }

    pub fn data_len(&self) -> usize {
        self.data.len()
    }

    #[inline(always)]
    pub(crate) fn index(&self, logical: usize) -> usize {
        logical & (self.ops.len() - 1)
    }

    pub fn register(&self) -> Option<LogToken> {
        loop {
            if self.inner.is_sealed() {
                return None;
            }
            assert_eq!(
                self.inner.tail.load(Ordering::Acquire),
                0,
                "bulk_nr: every replica must register before the first append"
            );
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
        self.inner.registered()
    }

    pub fn seal(&self, period: core::time::Duration) {
        self.inner.seal(period.as_nanos() as usize);
    }

    pub fn is_sealed(&self) -> bool {
        self.inner.is_sealed()
    }

    pub fn heartbeat_count(&self, r: usize) -> usize {
        self.inner.beats(r)
    }

    pub fn mark_dead(&self, r: usize) -> bool {
        self.inner.mark_dead(r)
    }

    pub fn is_dead(&self, r: usize) -> bool {
        self.inner.is_dead(r)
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

    pub fn dhead(&self) -> usize {
        self.inner.dhead.load(Ordering::Acquire)
    }

    pub fn dtail(&self) -> usize {
        self.inner.dtail.load(Ordering::Acquire)
    }

    pub fn dcommit(&self) -> usize {
        self.inner.dcommit()
    }

    pub fn dltail(&self, r: usize) -> usize {
        self.inner.dltails[r].load(Ordering::Acquire)
    }

    #[doc(hidden)]
    pub fn set_dltail(&self, idx: &LogToken, v: usize) {
        self.inner.dltails[idx.0 - 1].fetch_max(v, Ordering::AcqRel);
    }

    #[doc(hidden)]
    pub fn entry(&self, logical: usize) -> Option<(LogOp<W>, usize)> {
        let e = self.ops[self.index(logical)].as_ptr();
        unsafe {
            flush_object(e as *const Entry<LogOp<W>>);
            _mm_mfence();
            let e = ptr::read_volatile(e);
            e.operation.map(|o| (o, e.replica))
        }
    }

    pub fn reader(&self, idx: &LogToken) -> BulkReader<'_> {
        BulkReader {
            data: &self.data,
            inner: self.inner,
            me: idx.0 - 1,
        }
    }

    pub fn writer(&self) -> BulkWriter<'_> {
        BulkWriter { data: &self.data }
    }

    pub fn commit_bulk(&self, line_start: usize, src: &[u8]) {
        let lines = lines_for(src.len());
        if lines == 0 {
            return;
        }
        self.writer().write(line_start, src);
        unsafe { _mm_sfence() };
        self.inner.dcommit_advance(line_start, lines);
    }

    pub(crate) fn find_min_live_tail(&self) -> (usize, usize) {
        let n = self.registered();
        let mut best = (0, usize::MAX);
        for r in 0..n {
            if self.is_dead(r) {
                continue;
            }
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

    pub(crate) fn min_live_dltail(&self) -> (usize, usize) {
        let n = self.registered();
        let mut best = (0, usize::MAX);
        for r in 0..n {
            if self.is_dead(r) {
                continue;
            }
            let t = self.inner.dltails[r].load(Ordering::Acquire);
            if t < best.1 {
                best = (r, t);
            }
        }
        if best.1 == usize::MAX {
            (0, self.dhead())
        } else {
            best
        }
    }

    pub fn refresh_dhead(&self) -> usize {
        let (_, m) = self.min_live_dltail();
        let prev = self.inner.dhead.fetch_max(m, Ordering::AcqRel);
        core::cmp::max(prev, m)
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
        starts: &mut [usize],
        idx: &LogToken,
        mut s: F,
    ) -> Result<Option<usize>, AppendError> {
        let nops = ops.len();
        if nops == 0 {
            return Ok(None);
        }
        assert!(nops <= GC_FROM_HEAD);
        assert!(starts.len() >= nops);
        let need: usize = ops.iter().map(|o| lines_for(o.bytes)).sum();
        assert!(need <= DBATCH_MAX);
        let me = idx.0 - 1;
        let len = self.ops.len();
        let dcap = self.data.len();
        let mut waitgc = 1;

        loop {
            self.inner.mcs_acquire(me);
            let tail = self.inner.tail.load(Ordering::Acquire);
            let head = self.inner.head.load(Ordering::Acquire);

            if tail > head + len - GC_FROM_HEAD {
                self.inner.mcs_release(me);
                if waitgc % WARN_THRESHOLD == 0 {
                    let (r, _) = self.find_min_live_tail();
                    warn!(
                        "append(ops.len()={}, {}) waits for gc on {}",
                        nops, idx.0, r
                    );
                    return Err(AppendError::NoLogSpace(r));
                }
                waitgc += 1;
                self.exec(idx, &mut s);
                if let Err(r) = self.advance_head(idx, &mut s) {
                    return Err(AppendError::NoLogSpace(r));
                }
                relax();
                continue;
            }

            let dtail = self.inner.dtail.load(Ordering::Acquire);
            if need > 0 && dtail + need > self.refresh_dhead() + dcap {
                self.inner.mcs_release(me);
                let (r, _) = self.min_live_dltail();
                return Err(AppendError::NoDataSpace(r));
            }

            let advance = tail + nops > head + len - GC_FROM_HEAD;
            self.inner.tail.store(tail + nops, Ordering::Release);
            self.inner.dtail.store(dtail + need, Ordering::Release);
            self.inner.mcs_release(me);

            let mut cursor = dtail;
            for (i, op) in ops.iter().enumerate() {
                starts[i] = cursor;
                cursor += lines_for(op.bytes);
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
            let (r, min) = self.find_min_live_tail();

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
        for c in [&i.dtail, &i.dhead, &i.dcommit] {
            c.store(0, Ordering::SeqCst);
        }
        i.next.store(1, Ordering::SeqCst);
        i.mcs_tail.store(NIL, Ordering::SeqCst);
        for r in 0..MAX_REPLICAS_PER_LOG {
            i.ltails[r].store(0, Ordering::SeqCst);
            i.dltails[r].store(0, Ordering::SeqCst);
            i.dead[r].store(false, Ordering::SeqCst);
            i.heartbeats[r].store(0, Ordering::SeqCst);
        }
        i.hb_epoch.store(0, Ordering::SeqCst);
        i.hb_period.store(0, Ordering::SeqCst);
        for e in self.ops.iter() {
            ptr::write(e.as_ptr(), Entry::default());
        }
    }
}

pub struct BulkReader<'a> {
    data: &'a [CacheLine],
    inner: &'a LogInner,
    me: usize,
}

impl<'a> BulkReader<'a> {
    fn check(&self, line_start: usize) {
        if self.inner.dead[self.me].load(Ordering::Acquire) {
            panic!("bulk_nr: replica {} was marked dead", self.me);
        }
        if line_start < self.inner.dhead.load(Ordering::Acquire) {
            panic!("bulk_nr: data at line {} was reclaimed", line_start);
        }
    }

    pub fn read(&self, line_start: usize, bytes: usize, dst: &mut [u8]) {
        let dst = &mut dst[..bytes];
        let n = lines_for(bytes);
        if n == 0 {
            return;
        }
        self.check(line_start);
        debug_assert!(line_start + n <= self.inner.dcommit());
        let cap = self.data.len();
        for i in 0..n {
            let l = &self.data[(line_start + i) & (cap - 1)];
            unsafe { flush_cache_line(l.0.get() as *const u8) };
        }
        unsafe { _mm_mfence() };

        let base = self.data.as_ptr() as *const u8;
        let off = (line_start & (cap - 1)) * LINE;
        let first = core::cmp::min(bytes, cap * LINE - off);
        unsafe {
            ptr::copy_nonoverlapping(base.add(off), dst.as_mut_ptr(), first);
            if first < bytes {
                ptr::copy_nonoverlapping(
                    base,
                    dst.as_mut_ptr().add(first),
                    bytes - first,
                );
            }
        }
        self.check(line_start);
    }
}

pub struct BulkWriter<'a> {
    data: &'a [CacheLine],
}

impl<'a> BulkWriter<'a> {
    pub fn write(&self, line_start: usize, src: &[u8]) {
        let bytes = src.len();
        let n = lines_for(bytes);
        if n == 0 {
            return;
        }
        let cap = self.data.len();
        assert!(n <= cap);
        let base = self.data.as_ptr() as *mut CacheLine as *mut u8;
        let off = (line_start & (cap - 1)) * LINE;
        let first = core::cmp::min(bytes, cap * LINE - off);
        unsafe {
            ptr::copy_nonoverlapping(src.as_ptr(), base.add(off), first);
            if first < bytes {
                ptr::copy_nonoverlapping(
                    src.as_ptr().add(first),
                    base,
                    bytes - first,
                );
            }
        }
        for i in 0..n {
            let l = &self.data[(line_start + i) & (cap - 1)];
            unsafe { flush_cache_line(l.0.get() as *const u8) };
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    extern crate std;

    use super::*;
    use std::sync::Arc;
    use std::vec;
    use std::vec::Vec;

    type L = Log<u64>;

    fn op(v: u64, bytes: usize) -> LogOp<u64> {
        LogOp { op: v, bytes }
    }

    fn nop<W>(_o: LogOp<W>, _m: bool) {}

    #[test]
    fn entry_is_cache_padded() {
        assert_eq!(L::entry_size() % 128, 0);
        assert_eq!(size_of::<CacheLine>(), 64);
    }

    #[test]
    fn append_assigns_line_starts() {
        let l = L::new_heap(0, 0);
        let t = l.register().unwrap();
        let ops = [op(1, 0), op(2, 1), op(3, 64), op(4, 65), op(5, 0)];
        let mut starts = [0; 5];
        assert!(l.append(&ops, &mut starts, &t, nop).is_ok());
        assert_eq!(starts, [0, 0, 1, 2, 4]);
        assert_eq!(l.dtail(), 4);
        assert_eq!(l.tail(), 5);
        assert_eq!(l.commit_tail(), 5);
        assert_eq!(l.dcommit(), 0);
    }

    #[test]
    fn dcommit_advances_in_order() {
        let l = Arc::new(L::new_heap(0, 0));
        let t = l.register().unwrap();
        let sizes = [100usize, 3000, 64, 1, 700, 5000, 9];
        let ops: Vec<_> = sizes
            .iter()
            .enumerate()
            .map(|(i, b)| op(i as u64, *b))
            .collect();
        let mut starts = vec![0; ops.len()];
        l.append(&ops, &mut starts, &t, nop).unwrap();
        let total: usize = sizes.iter().map(|b| lines_for(*b)).sum();

        let mut hs = Vec::new();
        for (i, b) in sizes.iter().enumerate().rev() {
            let l = l.clone();
            let s = starts[i];
            let b = *b;
            hs.push(std::thread::spawn(move || {
                std::thread::sleep(std::time::Duration::from_millis(
                    (sizes.len() - i) as u64 * 5,
                ));
                let src = vec![i as u8; b];
                l.commit_bulk(s, &src);
                assert!(l.dcommit() >= s + lines_for(b));
            }));
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
        assert_eq!(l.dcommit(), 0);
        for h in hs {
            h.join().unwrap();
        }
        assert_eq!(l.dcommit(), total);

        let r = l.reader(&t);
        for (i, b) in sizes.iter().enumerate() {
            let mut dst = vec![0u8; *b];
            r.read(starts[i], *b, &mut dst);
            assert!(dst.iter().all(|x| *x == i as u8));
        }
    }

    #[test]
    fn replay_cursor_matches_line_starts_across_wrap() {
        let l = L::new_heap(0, 0);
        let a = l.register().unwrap();
        let b = l.register().unwrap();
        let cap = l.data_len();
        let mut cursors = [0usize; 2];
        let mut expected: Vec<usize> = Vec::new();
        let mut seen: [Vec<usize>; 2] = [Vec::new(), Vec::new()];
        let mut lines_total = 0;
        let mut k = 0u64;
        while lines_total < 3 * cap {
            for (who, t) in [(0usize, &a), (1usize, &b)] {
                let ops: Vec<_> = (0..7)
                    .map(|j| {
                        k += 1;
                        op(k, ((k * 7919) % 20000) as usize * (j % 2))
                    })
                    .collect();
                let mut starts = vec![0; ops.len()];
                loop {
                    let mut f = |o: LogOp<u64>, _m: bool| {
                        seen[who].push(cursors[who]);
                        cursors[who] += lines_for(o.bytes);
                    };
                    match l.append(&ops, &mut starts, t, &mut f) {
                        Ok(_) => break,
                        Err(_) => {
                            for (w, tt) in [(0usize, &a), (1usize, &b)] {
                                let mut g = |o: LogOp<u64>, _m: bool| {
                                    seen[w].push(cursors[w]);
                                    cursors[w] += lines_for(o.bytes);
                                };
                                l.exec(tt, &mut g);
                                l.set_dltail(tt, cursors[w]);
                            }
                        }
                    }
                }
                for (i, o) in ops.iter().enumerate() {
                    l.commit_bulk(starts[i], &vec![1u8; o.bytes]);
                    lines_total += lines_for(o.bytes);
                }
                expected.extend_from_slice(&starts);
                for (w, tt) in [(0usize, &a), (1usize, &b)] {
                    let mut g = |o: LogOp<u64>, _m: bool| {
                        seen[w].push(cursors[w]);
                        cursors[w] += lines_for(o.bytes);
                    };
                    l.exec(tt, &mut g);
                    l.set_dltail(tt, cursors[w]);
                }
            }
        }
        assert!(l.dhead() > cap);
        assert_eq!(seen[0], expected);
        assert_eq!(seen[1], expected);
    }

    #[test]
    fn unfinished_copy_does_not_delay_replay() {
        let l = L::new_heap(0, 0);
        let a = l.register().unwrap();
        let b = l.register().unwrap();
        let mut s1 = [0; 1];
        l.append(&[op(1, 4096)], &mut s1, &a, nop).unwrap();
        let mut s2 = [0; 2];
        l.append(&[op(2, 0), op(3, 0)], &mut s2, &b, nop).unwrap();
        assert_eq!(l.commit_tail(), 3);
        let mut n = 0;
        l.exec(&b, &mut |_o, _m| n += 1);
        assert_eq!(n, 3);
        assert_eq!(l.dcommit(), 0);
        l.commit_bulk(s1[0], &[7u8; 4096]);
        assert_eq!(l.dcommit(), 64);
    }

    #[test]
    fn batch_at_dbatch_max() {
        let l = L::new_heap(0, 0);
        let a = l.register().unwrap();
        let ops = [op(1, DBATCH_MAX * LINE)];
        let mut s = [0; 1];
        l.append(&ops, &mut s, &a, nop).unwrap();
        l.append(&ops, &mut s, &a, nop).unwrap();
        assert_eq!(s[0], DBATCH_MAX);
        assert_eq!(l.dtail(), 2 * DBATCH_MAX);
        let r = l.append(&ops, &mut s, &a, nop);
        assert_eq!(r, Err(AppendError::NoDataSpace(0)));
        l.commit_bulk(0, &vec![1u8; DBATCH_MAX * LINE]);
        l.set_dltail(&a, DBATCH_MAX);
        l.append(&ops, &mut s, &a, nop).unwrap();
        assert_eq!(s[0], 2 * DBATCH_MAX);
        assert_eq!(l.dhead(), DBATCH_MAX);
    }

    #[test]
    #[should_panic]
    fn oversized_batch_panics() {
        let l = L::new_heap(0, 0);
        let a = l.register().unwrap();
        let mut s = [0; 1];
        let _ = l.append(&[op(1, DBATCH_MAX * LINE + 1)], &mut s, &a, nop);
    }

    #[test]
    fn dead_replica_unblocks_gc() {
        let l = L::new_heap(0, 0);
        let a = l.register().unwrap();
        let _b = l.register().unwrap();
        let len = l.ops_len();
        let mut s = [0; 1];
        let mut appended = 0;
        loop {
            match l.append(&[op(1, 64)], &mut s, &a, nop) {
                Ok(_) => {
                    appended += 1;
                    l.exec(&a, &mut |_o, _m| {});
                    l.set_dltail(&a, l.dtail());
                    l.commit_bulk(s[0], &[0u8; 64]);
                }
                Err(e) => {
                    assert_eq!(e, AppendError::NoLogSpace(1));
                    break;
                }
            }
            assert!(appended <= len);
        }
        assert_eq!(l.head(), 0);
        assert!(l.mark_dead(1));
        assert!(!l.mark_dead(1));
        let mut last_head = 0;
        for _ in 0..3 * len {
            l.append(&[op(1, 64)], &mut s, &a, nop).unwrap();
            l.exec(&a, &mut |_o, _m| {});
            l.commit_bulk(s[0], &[0u8; 64]);
            l.set_dltail(&a, l.dcommit());
            assert!(l.head() >= last_head);
            last_head = l.head();
        }
        assert!(l.head() > len);
        assert!(l.refresh_dhead() > len);
    }

    #[test]
    #[should_panic]
    fn register_after_append_panics() {
        let l = L::new_heap(0, 0);
        let a = l.register().unwrap();
        let mut s = [0; 1];
        l.append(&[op(1, 0)], &mut s, &a, nop).unwrap();
        let _ = l.register();
    }

    #[test]
    #[should_panic]
    fn dead_reader_panics() {
        let l = L::new_heap(0, 0);
        let a = l.register().unwrap();
        let mut s = [0; 1];
        l.append(&[op(1, 64)], &mut s, &a, nop).unwrap();
        l.commit_bulk(s[0], &[0u8; 64]);
        l.mark_dead(0);
        let mut d = [0u8; 64];
        l.reader(&a).read(0, 64, &mut d);
    }

    #[test]
    fn mcs_mutual_exclusion() {
        let l = Arc::new(L::new_heap(0, 0));
        let counter = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let inside = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut hs = Vec::new();
        for me in 0..4 {
            let (l, c, inside) = (l.clone(), counter.clone(), inside.clone());
            hs.push(std::thread::spawn(move || {
                for _ in 0..20000 {
                    l.inner().mcs_acquire(me);
                    assert!(!inside.swap(true, Ordering::SeqCst));
                    let v = c.load(Ordering::Relaxed);
                    c.store(v + 1, Ordering::Relaxed);
                    inside.store(false, Ordering::SeqCst);
                    l.inner().mcs_release(me);
                }
            }));
        }
        for h in hs {
            h.join().unwrap();
        }
        assert_eq!(counter.load(Ordering::SeqCst), 80000);
    }

    #[test]
    fn raw_roundtrip() {
        let n = L::min_ops();
        let d = L::min_data();
        let inner =
            Box::leak(Box::new(core::mem::MaybeUninit::<LogInner>::uninit()));
        let ops: &mut [OpEntry<u64>] = Box::leak(
            (0..n)
                .map(|_| CachePadded::new(Cell::new(Entry::default())))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        );
        let data: &mut [CacheLine] = Box::leak(
            (0..d)
                .map(|_| CacheLine::default())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        );
        let (ip, op_, dp) = (
            inner.as_mut_ptr(),
            ops.as_mut_ptr() as *mut u8,
            data.as_mut_ptr() as *mut u8,
        );
        unsafe { L::init_raw(ip, op_, n, dp, d) };
        let a = unsafe { L::from_raw(ip, op_, n, dp, d) };
        let b = unsafe { L::from_raw(ip, op_, n, dp, d) };
        let t = a.register().unwrap();
        let _u = b.register().unwrap();
        let mut s = [0; 1];
        a.append(&[op(9, 10)], &mut s, &t, nop).unwrap();
        a.commit_bulk(s[0], b"0123456789");
        assert_eq!(
            b.entry(0).map(|(o, r)| (o.op, o.bytes, r)),
            Some((9, 10, 1))
        );
        let mut dst = [0u8; 10];
        b.reader(&t).read(0, 10, &mut dst);
        assert_eq!(&dst, b"0123456789");
    }
}
