// Copyright © 2019-2022 VMware, Inc. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0 OR MIT

use alloc::vec::Vec;
use core::cell::{Cell, RefCell};
use core::fmt::{self, Debug};
use core::hint::spin_loop;
#[cfg(not(loom))]
use core::sync::atomic::{AtomicUsize, Ordering};

use crossbeam_utils::CachePadded;
#[cfg(loom)]
use loom::sync::atomic::{AtomicUsize, Ordering};

use super::context::Context;
use super::log::WARN_THRESHOLD;
use super::log::{lines_for, AppendError, Log, LogOp, LogToken};
use super::log::{DBATCH_MAX, LINE};
use super::rwlock::RwLock;
use super::Dispatch;

pub use crate::replica::ReplicaId;
pub use crate::replica::ReplicaToken;
pub use crate::replica::MAX_THREADS_PER_REPLICA;

type W<D> = <D as Dispatch>::WriteOperation;
type R<D> = <D as Dispatch>::Response;

pub struct Replica<D>
where
    D: Sized + Dispatch + Sync,
{
    log_tkn: LogToken,
    combiner: CachePadded<AtomicUsize>,
    next: CachePadded<AtomicUsize>,
    contexts: Vec<Context<LogOp<W<D>>, R<D>>>,
    buffer: RefCell<Vec<LogOp<W<D>>>>,
    starts: RefCell<Vec<usize>>,
    inflight: RefCell<[usize; MAX_THREADS_PER_REPLICA]>,
    result: RefCell<Vec<(R<D>, usize)>>,
    dcursor: Cell<usize>,
    rr: Cell<usize>,
    data: CachePadded<RwLock<D>>,
}

unsafe impl<D> Sync for Replica<D> where D: Sized + Sync + Dispatch {}

impl<D> Debug for Replica<D>
where
    D: Sized + Sync + Dispatch,
{
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Replica")
    }
}

pub struct CombinerLock<'a, D>
where
    D: Sized + Dispatch + Sync,
{
    replica: &'a Replica<D>,
}

impl<D> Drop for CombinerLock<'_, D>
where
    D: Sized + Dispatch + Sync,
{
    fn drop(&mut self) {
        self.replica.combiner.store(0, Ordering::Release);
    }
}

impl<D> Debug for CombinerLock<'_, D>
where
    D: Sized + Dispatch + Sync,
{
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "CombinerLock")
    }
}

fn replay<D: Dispatch>(
    data: &mut D,
    dcursor: &Cell<usize>,
    o: LogOp<W<D>>,
) -> (R<D>, usize) {
    let ls = dcursor.get();
    let r = data.dispatch_mut(o.op, o.bytes, ls);
    dcursor.set(ls + lines_for(o.bytes));
    (r, ls)
}

impl<D> Replica<D>
where
    D: Sized + Default + Dispatch + Sync,
{
    pub fn new(log_tkn: LogToken) -> Replica<D> {
        Replica::with_data(log_tkn, Default::default())
    }
}

impl<D> Replica<D>
where
    D: Sized + Dispatch + Sync,
{
    pub fn with_data(log_tkn: LogToken, d: D) -> Replica<D> {
        let mut contexts = Vec::with_capacity(MAX_THREADS_PER_REPLICA);
        for _ in 0..MAX_THREADS_PER_REPLICA {
            contexts.push(Default::default());
        }
        let cap = MAX_THREADS_PER_REPLICA
            * Context::<LogOp<W<D>>, R<D>>::batch_size();
        Replica {
            log_tkn,
            combiner: CachePadded::new(AtomicUsize::new(0)),
            next: CachePadded::new(AtomicUsize::new(1)),
            contexts,
            buffer: RefCell::new(Vec::with_capacity(cap)),
            starts: RefCell::new(Vec::with_capacity(cap)),
            inflight: RefCell::new([0; MAX_THREADS_PER_REPLICA]),
            result: RefCell::new(Vec::with_capacity(cap)),
            dcursor: Cell::new(0),
            rr: Cell::new(0),
            data: CachePadded::new(RwLock::<D>::new(d)),
        }
    }

    pub fn node(&self) -> usize {
        self.log_tkn.0 - 1
    }

    pub fn register(&self) -> Option<ReplicaToken> {
        loop {
            let idx = self.next.load(Ordering::SeqCst);
            if idx > MAX_THREADS_PER_REPLICA {
                return None;
            }
            if self
                .next
                .compare_exchange_weak(
                    idx,
                    idx + 1,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok()
            {
                return Some(ReplicaToken(idx));
            }
        }
    }

    pub fn execute_mut(
        &self,
        slog: &Log<W<D>>,
        op: W<D>,
        idx: ReplicaToken,
    ) -> R<D> {
        self.execute_log_op(slog, LogOp { op, bytes: 0 }, idx).0
    }

    pub fn execute_mut_bulk_begin(
        &self,
        slog: &Log<W<D>>,
        op: W<D>,
        bytes: usize,
        idx: ReplicaToken,
    ) -> (R<D>, usize) {
        assert!(bytes <= DBATCH_MAX * LINE, "bulk write too large");
        self.execute_log_op(slog, LogOp { op, bytes }, idx)
    }

    fn execute_log_op(
        &self,
        slog: &Log<W<D>>,
        op: LogOp<W<D>>,
        idx: ReplicaToken,
    ) -> (R<D>, usize) {
        while !self.contexts[idx.tid() - 1].enqueue(op) {
            self.try_combine(slog);
            spin_loop();
            #[cfg(loom)]
            loom::thread::yield_now();
        }
        self.try_combine(slog);
        self.get_response(slog, idx.tid())
    }

    pub fn execute<'rop>(
        &self,
        slog: &Log<W<D>>,
        op: <D as Dispatch>::ReadOperation<'rop>,
        idx: ReplicaToken,
    ) -> R<D> {
        let ctail = slog.get_ctail();
        while !slog.is_replica_synced_for_reads(&self.log_tkn, ctail) {
            self.try_combine(slog);
            spin_loop();
            #[cfg(loom)]
            loom::thread::yield_now();
        }

        loop {
            let end = {
                let g = self.data.read(idx.tid() - 1);
                match g.read_needs(&op) {
                    None => return g.dispatch(op),
                    Some(end) => end,
                }
            };
            while slog.dcommit() < end {
                spin_loop();
                #[cfg(loom)]
                loom::thread::yield_now();
            }
            self.try_sync(slog);
            spin_loop();
            #[cfg(loom)]
            loom::thread::yield_now();
        }
    }

    fn get_response(&self, slog: &Log<W<D>>, idx: usize) -> (R<D>, usize) {
        let mut iter = 0;
        let interval = if cfg!(loom) { 1 } else { 1 << 10 };
        loop {
            if let Some(r) = self.contexts[idx - 1].res() {
                return r;
            }
            iter += 1;
            #[cfg(loom)]
            loom::thread::yield_now();
            if iter == interval {
                self.try_combine(slog);
                iter = 0;
            }
            spin_loop();
        }
    }

    #[doc(hidden)]
    pub fn verify<F: FnMut(&D)>(&self, slog: &Log<W<D>>, mut v: F) {
        let _lock = self.acquire_combiner_lock_blocking();
        let mut data = self.data.write(self.next.load(Ordering::Relaxed));
        self.exec_drain_locked(slog, &mut data, &mut |_r, _ls| {});
        v(&data);
    }

    pub fn sync(&self, slog: &Log<W<D>>) {
        let target = slog.commit_tail();
        while slog.ltail(self.node()) < target {
            self.try_sync(slog);
            spin_loop();
            #[cfg(loom)]
            loom::thread::yield_now();
        }
    }

    pub fn try_sync(&self, slog: &Log<W<D>>) {
        if let Some(_lock) = self.acquire_combiner_lock() {
            let mut data = self.data.write(self.next.load(Ordering::Relaxed));
            self.exec_drain_locked(slog, &mut data, &mut |_r, _ls| {
                panic!("Ups -- we just lost a result?");
            });
        }
    }

    pub fn tick(&self, slog: &Log<W<D>>) {
        self.try_sync(slog);
    }

    fn exec_drain_locked<F: FnMut(R<D>, usize)>(
        &self,
        slog: &Log<W<D>>,
        data: &mut D,
        mine: &mut F,
    ) {
        let mut f = |o: LogOp<W<D>>, m: bool| {
            let (r, ls) = replay(data, &self.dcursor, o);
            if m {
                mine(r, ls);
            }
        };
        slog.exec(&self.log_tkn, &mut f);
        self.drain_locked(slog, data);
    }

    fn drain_locked(&self, slog: &Log<W<D>>, data: &mut D) {
        let dc = slog.dcommit();
        data.bulk_drain(dc, &slog.reader(&self.log_tkn));
        let v = core::cmp::min(dc, self.dcursor.get());
        slog.set_dltail(&self.log_tkn, v);
    }

    fn acquire_combiner_lock(&self) -> Option<CombinerLock<D>> {
        if self.combiner.load(Ordering::Relaxed) != 0 {
            #[cfg(loom)]
            loom::thread::yield_now();
            return None;
        }
        if self
            .combiner
            .compare_exchange_weak(0, 1, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
        {
            Some(CombinerLock { replica: self })
        } else {
            #[cfg(loom)]
            loom::thread::yield_now();
            None
        }
    }

    fn acquire_combiner_lock_blocking(&self) -> CombinerLock<D> {
        loop {
            if let Some(l) = self.acquire_combiner_lock() {
                return l;
            }
            spin_loop();
        }
    }

    fn try_combine(&self, slog: &Log<W<D>>) {
        if let Some(lock) = self.acquire_combiner_lock() {
            self.combine(slog, lock);
        }
    }

    fn order(&self, n: usize) -> impl Iterator<Item = usize> {
        let m = n.saturating_sub(1);
        let start = self.rr.get();
        (0..m).map(move |j| 1 + (start + j) % m)
    }

    fn collect_thread_ops(
        &self,
        n: usize,
        cap: usize,
        buffer: &mut Vec<LogOp<W<D>>>,
        operations: &mut [usize],
    ) {
        let mut lines = 0;
        let mut full = false;
        for i in self.order(n) {
            let c = &self.contexts[i - 1];
            let (h, t) = c.window();
            let mut k = 0;
            for j in h..t {
                let op = c.op_at(j);
                let l = lines_for(op.bytes);
                if l > 0 && (full || lines + l > cap) {
                    full = true;
                    break;
                }
                lines += l;
                buffer.push(op);
                k += 1;
            }
            operations[i - 1] = k;
        }
    }

    pub(crate) fn combine<'r>(
        &'r self,
        slog: &Log<W<D>>,
        _lock: CombinerLock<'r, D>,
    ) {
        let n = self.next.load(Ordering::Relaxed);
        let mut results = self.result.borrow_mut();
        let mut buffer = self.buffer.borrow_mut();
        let mut starts = self.starts.borrow_mut();
        let mut operations = self.inflight.borrow_mut();
        results.clear();
        buffer.clear();

        {
            let mut data = self.data.write(n);
            self.exec_drain_locked(slog, &mut data, &mut |_r, _ls| {
                panic!("Ups -- we just lost a result?");
            });
        }

        let avail = (slog.refresh_dhead() + slog.data_len())
            .saturating_sub(slog.dtail());
        let cap = core::cmp::min(DBATCH_MAX, avail);
        self.collect_thread_ops(n, cap, &mut buffer, operations.as_mut_slice());
        starts.clear();
        starts.resize(buffer.len(), 0);

        let mut iteration: usize = 0;
        loop {
            let res = {
                let mut data = self.data.write(n);
                let f = |o: LogOp<W<D>>, mine: bool| {
                    let (r, ls) = replay(&mut *data, &self.dcursor, o);
                    if mine {
                        results.push((r, ls));
                    }
                };
                slog.append(&buffer, &mut starts, &self.log_tkn, f)
            };
            match res {
                Ok(_) => break,
                Err(e) => {
                    iteration += 1;
                    if iteration % WARN_THRESHOLD == 0 {
                        warn!(
                            "replica {} waits for space: {:?}",
                            self.node(),
                            e
                        );
                    }
                    {
                        let mut data = self.data.write(n);
                        self.exec_drain_locked(
                            slog,
                            &mut data,
                            &mut |r, ls| results.push((r, ls)),
                        );
                    }
                    if let AppendError::NoDataSpace(_) = e {
                        debug_assert!(results.is_empty());
                        buffer.clear();
                        self.collect_thread_ops(
                            n,
                            0,
                            &mut buffer,
                            operations.as_mut_slice(),
                        );
                        if buffer.is_empty() {
                            return;
                        }
                        starts.clear();
                        starts.resize(buffer.len(), 0);
                        continue;
                    }
                    spin_loop();
                    #[cfg(loom)]
                    loom::thread::yield_now();
                }
            }
        }

        {
            let mut data = self.data.write(n);
            self.exec_drain_locked(slog, &mut data, &mut |r, ls| {
                results.push((r, ls))
            });
        }

        debug_assert_eq!(results.len(), buffer.len());
        for i in 0..results.len() {
            debug_assert_eq!(results[i].1, starts[i]);
        }

        let mut it = results.drain(..);
        for i in self.order(n) {
            for _ in 0..operations[i - 1] {
                let (r, ls) = it.next().expect("missing response");
                self.contexts[i - 1].enqueue_resp(r, ls);
            }
            operations[i - 1] = 0;
        }
        self.rr.set(self.rr.get().wrapping_add(1));
    }
}

#[cfg(all(test, not(loom)))]
pub(crate) mod test {
    extern crate std;

    use super::super::log::BulkReader;
    use super::*;

    #[derive(Default)]
    pub(crate) struct Data {
        pub(crate) junk: u64,
        pub(crate) lines: std::vec::Vec<(usize, usize)>,
    }

    impl Dispatch for Data {
        type ReadOperation<'rop> = u64;
        type WriteOperation = u64;
        type Response = Result<u64, ()>;

        fn dispatch(&self, _op: Self::ReadOperation<'_>) -> Self::Response {
            Ok(self.junk)
        }

        fn dispatch_mut(
            &mut self,
            _op: Self::WriteOperation,
            bytes: usize,
            line_start: usize,
        ) -> Self::Response {
            self.junk += 1;
            self.lines.push((bytes, line_start));
            Ok(107)
        }

        fn bulk_drain(&mut self, _dcommit: usize, _ring: &BulkReader) {}

        fn read_needs(&self, _op: &Self::ReadOperation<'_>) -> Option<usize> {
            None
        }
    }

    #[test]
    fn execute_mut_and_read() {
        let slog = Log::<u64>::new_heap(0, 0);
        let lt = slog.register().unwrap();
        let repl = Replica::<Data>::new(lt);
        let idx = repl.register().unwrap();
        assert_eq!(Ok(107), repl.execute_mut(&slog, 121, idx));
        assert_eq!(Ok(1), repl.execute(&slog, 11, idx));
    }

    #[test]
    fn bulk_begin_returns_line_start() {
        let slog = Log::<u64>::new_heap(0, 0);
        let lt = slog.register().unwrap();
        let repl = Replica::<Data>::new(lt);
        let idx = repl.register().unwrap();
        let (_, a) = repl.execute_mut_bulk_begin(&slog, 1, 100, idx);
        let (_, b) = repl.execute_mut_bulk_begin(&slog, 2, 0, idx);
        let (_, c) = repl.execute_mut_bulk_begin(&slog, 3, 64, idx);
        assert_eq!((a, b, c), (0, 2, 2));
        repl.verify(&slog, |d| {
            assert_eq!(d.lines, std::vec![(100, 0), (0, 2), (64, 2)]);
        });
    }

    #[test]
    fn collect_caps_bulk_lines() {
        let slog = Log::<u64>::new_heap(0, 0);
        let lt = slog.register().unwrap();
        let repl = Replica::<Data>::new(lt);
        let _t1 = repl.register().unwrap();
        let _t2 = repl.register().unwrap();
        let big = DBATCH_MAX * LINE / 2;
        repl.contexts[0].enqueue(LogOp { op: 1, bytes: big });
        repl.contexts[0].enqueue(LogOp { op: 2, bytes: 0 });
        repl.contexts[0].enqueue(LogOp {
            op: 3,
            bytes: big + 1,
        });
        repl.contexts[0].enqueue(LogOp { op: 4, bytes: 0 });
        repl.contexts[1].enqueue(LogOp { op: 5, bytes: 0 });
        repl.contexts[1].enqueue(LogOp { op: 6, bytes: big });
        repl.contexts[1].enqueue(LogOp { op: 7, bytes: 0 });
        let mut buf = Vec::new();
        let mut ops = [0; MAX_THREADS_PER_REPLICA];
        let n = repl.next.load(Ordering::Relaxed);
        repl.collect_thread_ops(n, DBATCH_MAX, &mut buf, &mut ops);
        let got: Vec<u64> = buf.iter().map(|o| o.op).collect();
        assert_eq!(got, std::vec![1, 2, 5]);
        assert_eq!(&ops[..2], &[2, 1]);

        repl.try_combine(&slog);
        assert_eq!(repl.contexts[0].window(), (2, 4));
        repl.try_combine(&slog);
        assert_eq!(repl.contexts[0].window(), (2, 4));
        assert_eq!(repl.contexts[1].window(), (3, 3));
        repl.try_combine(&slog);
        assert_eq!(repl.contexts[0].window(), (4, 4));
        repl.verify(&slog, |d| {
            let ls: Vec<usize> = d.lines.iter().map(|x| x.1).collect();
            let h = DBATCH_MAX / 2;
            assert_eq!(ls, std::vec![0, h, h, h, 2 * h, 2 * h, 3 * h + 1]);
        });
    }
}
