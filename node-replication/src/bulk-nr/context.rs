// Copyright © 2019-2022 VMware, Inc. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0 OR MIT

use core::cell::{Cell, UnsafeCell};
use core::sync::atomic::{AtomicUsize, Ordering};

use crossbeam_utils::CachePadded;

pub(crate) use crate::context::MAX_PENDING_OPS;

pub(crate) struct PendingOperation<T, R> {
    op: UnsafeCell<Option<T>>,
    resp: Cell<Option<R>>,
    line_start: Cell<usize>,
}

impl<T, R> Default for PendingOperation<T, R> {
    fn default() -> Self {
        PendingOperation {
            op: UnsafeCell::new(None),
            resp: Cell::new(None),
            line_start: Cell::new(0),
        }
    }
}

#[repr(align(64))]
pub(crate) struct Context<T: Copy, R> {
    batch: [CachePadded<PendingOperation<T, R>>; MAX_PENDING_OPS],
    tail: CachePadded<AtomicUsize>,
    head: CachePadded<AtomicUsize>,
    comb: CachePadded<AtomicUsize>,
}

impl<T: Copy, R> Default for Context<T, R> {
    fn default() -> Self {
        Context {
            batch: core::array::from_fn(|_| {
                CachePadded::new(Default::default())
            }),
            tail: CachePadded::new(AtomicUsize::new(0)),
            head: CachePadded::new(AtomicUsize::new(0)),
            comb: CachePadded::new(AtomicUsize::new(0)),
        }
    }
}

impl<T: Copy, R> Context<T, R> {
    #[inline(always)]
    fn index(&self, logical: usize) -> usize {
        logical & (MAX_PENDING_OPS - 1)
    }

    pub(crate) fn batch_size() -> usize {
        MAX_PENDING_OPS
    }

    pub(crate) fn enqueue(&self, op: T) -> bool {
        let t = self.tail.load(Ordering::Relaxed);
        let h = self.head.load(Ordering::Relaxed);
        if t - h == MAX_PENDING_OPS {
            return false;
        }
        unsafe { *self.batch[self.index(t)].op.get() = Some(op) };
        self.tail.store(t + 1, Ordering::Release);
        true
    }

    pub(crate) fn window(&self) -> (usize, usize) {
        let h = self.comb.load(Ordering::Relaxed);
        let t = self.tail.load(Ordering::Acquire);
        assert!(h <= t, "Combiner head advanced beyond the context tail");
        (h, t)
    }

    pub(crate) fn op_at(&self, logical: usize) -> T {
        unsafe { (*self.batch[self.index(logical)].op.get()).unwrap() }
    }

    pub(crate) fn enqueue_resp(&self, response: R, line_start: usize) {
        let c = self.comb.load(Ordering::Relaxed);
        let e = &self.batch[self.index(c)];
        e.resp.replace(Some(response));
        e.line_start.set(line_start);
        self.comb.store(c + 1, Ordering::Release);
    }

    pub(crate) fn res(&self) -> Option<(R, usize)> {
        let s = self.head.load(Ordering::Relaxed);
        let f = self.comb.load(Ordering::Acquire);
        if s == f {
            return None;
        }
        assert!(s < f, "Context head advanced beyond the combiner");
        let e = &self.batch[self.index(s)];
        let r = e.resp.take();
        let ls = e.line_start.get();
        self.head.store(s + 1, Ordering::Release);
        r.map(|r| (r, ls))
    }
}

#[cfg(all(test, not(loom)))]
mod test {
    use super::*;

    #[test]
    fn prefix_and_line_starts() {
        let c = Context::<u64, u64>::default();
        for i in 0..5 {
            assert!(c.enqueue(i));
        }
        let (h, t) = c.window();
        assert_eq!((h, t), (0, 5));
        assert_eq!(c.op_at(2), 2);
        c.enqueue_resp(10, 7);
        c.enqueue_resp(11, 9);
        assert_eq!(c.window(), (2, 5));
        assert_eq!(c.res(), Some((10, 7)));
        assert_eq!(c.res(), Some((11, 9)));
        assert_eq!(c.res(), None);
    }

    #[test]
    fn full_context_rejects() {
        let c = Context::<u64, u64>::default();
        for i in 0..MAX_PENDING_OPS as u64 {
            assert!(c.enqueue(i));
        }
        assert!(!c.enqueue(99));
    }
}
