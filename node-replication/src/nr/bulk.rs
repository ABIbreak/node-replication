// Copyright © 2019-2022 VMware, Inc. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0 OR MIT

// AI: The bulk data ring that sits beside the operation log. Operations that
// AI: carry data (file writes) reserve whole 64-byte cache lines in it, in
// AI: log order, when they are appended. The data itself is filled in after
// AI: the append, and the entry is marked complete once it is flushed, so
// AI: the log never waits on bulk data movement.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::cell::UnsafeCell;
use core::sync::atomic::{AtomicU64, AtomicU8, AtomicUsize, Ordering};

use crossbeam_utils::CachePadded;

use crate::slots::Slots;

pub const LINE: usize = 64;

#[repr(C, align(64))]
pub struct Line(UnsafeCell<[u8; LINE]>);

impl Default for Line {
    fn default() -> Self {
        Line(UnsafeCell::new([0; LINE]))
    }
}

/// AI: Where an entry sits in the log and in the bulk ring.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct LogPos {
    pub idx: usize,
    pub bulk_pos: u64,
    pub bulk_len: usize,
}

/// AI: Per-entry metadata: the entry's bulk reservation and whether its data
/// AI: is complete (`done == idx + 1`).
#[derive(Default)]
pub struct Meta {
    pub(crate) bulk_pos: u64,
    pub(crate) bulk_len: usize,
    pub(crate) done: AtomicUsize,
}

pub struct Bulk {
    pub(crate) lines: Slots<Line>,
    pub(crate) alloc: CachePadded<AtomicU64>,
}

impl Default for Bulk {
    fn default() -> Self {
        Bulk {
            lines: Slots::empty(),
            alloc: CachePadded::new(AtomicU64::new(0)),
        }
    }
}

impl Bulk {
    /// AI: An in-process ring of `bytes` (rounded up to whole lines).
    pub fn with_bytes(bytes: usize) -> Self {
        let mut v = Vec::with_capacity(lines_for(bytes));
        v.resize_with(v.capacity(), Line::default);
        Bulk {
            lines: Slots::owned(Box::from(v)),
            alloc: CachePadded::new(AtomicU64::new(0)),
        }
    }

    /// AI: Capacity in lines.
    pub fn lines(&self) -> usize {
        self.lines.len()
    }

    pub(crate) fn fit(&self, pos: u64, n: usize) -> u64 {
        let cap = self.lines() as u64;
        let at = pos % cap;
        if at + n as u64 > cap {
            pos + (cap - at)
        } else {
            pos
        }
    }

    pub(crate) fn ptr(&self, pos: u64) -> *mut u8 {
        let at = (pos % self.lines() as u64) as usize;
        self.lines[at].0.get() as *mut u8
    }
}

/// AI: Lines needed for `bytes` bytes of data.
pub const fn lines_for(bytes: usize) -> usize {
    bytes.div_ceil(LINE)
}

/// AI: How `flush` and `invalidate` write back and drop cache lines.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum FlushMode {
    None = 0,
    Clflush = 1,
    Clflushopt = 2,
}

static FLUSH_MODE: AtomicU8 = AtomicU8::new(FlushMode::None as u8);

/// AI: Selects the flush instruction; the caller checks CPU support.
pub fn set_flush_mode(mode: FlushMode) {
    FLUSH_MODE.store(mode as u8, Ordering::Relaxed);
}

#[cfg(target_arch = "x86_64")]
unsafe fn clflushopt_lines(ptr: *const u8, len: usize) {
    let start = ptr as usize / LINE * LINE;
    let end = ptr as usize + len;
    let mut at = start;
    while at < end {
        unsafe {
            core::arch::asm!(
                "clflushopt [{0}]",
                in(reg) at,
                options(nostack, preserves_flags)
            )
        };
        at += LINE;
    }
}

#[cfg(target_arch = "x86_64")]
unsafe fn clflush_lines(ptr: *const u8, len: usize) {
    use core::arch::x86_64::_mm_clflush;
    let start = ptr as usize / LINE * LINE;
    let end = ptr as usize + len;
    let mut at = start;
    while at < end {
        unsafe { _mm_clflush(at as *const u8) };
        at += LINE;
    }
}

#[cfg(target_arch = "x86_64")]
fn flush_lines(ptr: *const u8, len: usize) -> bool {
    match FLUSH_MODE.load(Ordering::Relaxed) {
        2 => unsafe { clflushopt_lines(ptr, len) },
        1 => unsafe { clflush_lines(ptr, len) },
        _ => return false,
    }
    true
}

#[cfg(not(target_arch = "x86_64"))]
fn flush_lines(_ptr: *const u8, _len: usize) -> bool {
    false
}

/// AI: Writes back the lines covering `[ptr, ptr + len)` and orders that
/// AI: before later stores (such as marking the entry complete).
pub fn flush(ptr: *const u8, len: usize) {
    if flush_lines(ptr, len) {
        #[cfg(target_arch = "x86_64")]
        unsafe {
            core::arch::x86_64::_mm_sfence()
        };
    }
}

/// AI: Drops this CPU's copies of the lines covering `[ptr, ptr + len)`, so
/// AI: that following loads see what another node wrote back.
pub fn invalidate(ptr: *const u8, len: usize) {
    if flush_lines(ptr, len) {
        #[cfg(target_arch = "x86_64")]
        unsafe {
            core::arch::x86_64::_mm_mfence()
        };
    }
}
