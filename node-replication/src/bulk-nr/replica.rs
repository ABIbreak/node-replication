// Copyright © 2019-2022 VMware, Inc. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0 OR MIT

use alloc::vec::Vec;
use core::cell::RefCell;
use core::fmt::{self, Debug};
use core::hint::spin_loop;
#[cfg(not(loom))]
use core::sync::atomic::{AtomicUsize, Ordering};

use crossbeam_utils::CachePadded;
#[cfg(loom)]
use loom::sync::atomic::{AtomicUsize, Ordering};

use super::context::Context;
use super::log::{Log, LogToken};
use super::rwlock::RwLock;
use super::Dispatch;

pub use crate::replica::ReplicaId;
pub use crate::replica::ReplicaToken;
pub use crate::replica::MAX_THREADS_PER_REPLICA;

pub enum ReplicaError<'r, D>
where
    D: Sized + Dispatch + Sync,
{
    NoLogSpace(ReplicaId, CombinerLock<'r, D>),

    GcFailed(ReplicaId),
}

impl<D> Debug for ReplicaError<'_, D>
where
    D: Sized + Dispatch + Sync,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReplicaError::NoLogSpace(rid, _cl) => {
                write!(f, "ReplicaError::NoLogSpace(rid = {})", rid)
            }
            ReplicaError::GcFailed(rid) => {
                write!(f, "ReplicaError::GcFailed(rid = {})", rid)
            }
        }
    }
}

pub struct Replica<D>
where
    D: Sized + Dispatch + Sync,
{
    log_tkn: LogToken,

    combiner: CachePadded<AtomicUsize>,

    next: CachePadded<AtomicUsize>,

    contexts: Vec<
        Context<<D as Dispatch>::WriteOperation, <D as Dispatch>::Response>,
    >,

    buffer: RefCell<Vec<<D as Dispatch>::WriteOperation>>,

    inflight: RefCell<[usize; MAX_THREADS_PER_REPLICA]>,

    result: RefCell<Vec<<D as Dispatch>::Response>>,

    data: CachePadded<RwLock<D>>,
}

unsafe impl<D> Sync for Replica<D> where D: Sized + Sync + Dispatch {}

impl<D> core::fmt::Debug for Replica<D>
where
    D: Sized + Sync + Dispatch,
{
    fn fmt(&self, f: &mut core::fmt::Formatter) -> core::fmt::Result {
        write!(f, "Replica")
    }
}

impl<D> Replica<D>
where
    D: Sized + Default + Dispatch + Sync,
{
    pub fn new(log_tkn: LogToken) -> Replica<D> {
        Replica::with_data(log_tkn, Default::default())
    }
}

pub struct CombinerLock<'a, D>
where
    D: Sized + Dispatch + Sync,
{
    replica: &'a Replica<D>,
}

impl<'a, D> CombinerLock<'a, D>
where
    D: Sized + Dispatch + Sync,
{
    unsafe fn new(replica: &'a Replica<D>) -> Self {
        Self { replica }
    }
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

impl<D> Replica<D>
where
    D: Sized + Dispatch + Sync,
{
    pub fn with_data(log_tkn: LogToken, d: D) -> Replica<D> {
        let mut contexts = Vec::with_capacity(MAX_THREADS_PER_REPLICA);
        for _idx in 0..MAX_THREADS_PER_REPLICA {
            contexts.push(Default::default());
        }

        Replica {
            log_tkn,
            combiner: CachePadded::new(AtomicUsize::new(0)),
            next: CachePadded::new(AtomicUsize::new(1)),
            contexts,
            buffer: RefCell::new(Vec::with_capacity(
                MAX_THREADS_PER_REPLICA
                    * Context::<
                        <D as Dispatch>::WriteOperation,
                        <D as Dispatch>::Response,
                    >::batch_size(),
            )),
            inflight: RefCell::new([0; MAX_THREADS_PER_REPLICA]),
            result: RefCell::new(Vec::with_capacity(
                MAX_THREADS_PER_REPLICA
                    * Context::<
                        <D as Dispatch>::WriteOperation,
                        <D as Dispatch>::Response,
                    >::batch_size(),
            )),
            data: CachePadded::new(RwLock::<D>::new(d)),
        }
    }

    pub fn register(&self) -> Option<ReplicaToken> {
        loop {
            let idx = self.next.load(Ordering::SeqCst);

            if idx > MAX_THREADS_PER_REPLICA {
                return None;
            };

            if self.next.compare_exchange_weak(
                idx,
                idx + 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) != Ok(idx)
            {
                continue;
            };

            return Some(ReplicaToken(idx));
        }
    }

    pub fn execute_mut(
        &self,
        slog: &Log<<D as Dispatch>::WriteOperation>,
        op: <D as Dispatch>::WriteOperation,
        idx: ReplicaToken,
    ) -> Result<<D as Dispatch>::Response, ReplicaError<D>> {
        while !self.make_pending(op.clone(), idx.tid()) {
            #[cfg(loom)]
            loom::thread::yield_now();
        }
        self.try_combine(slog)?;

        self.get_response(slog, idx.tid())
    }

    pub fn execute_mut_locked<'lock>(
        &'lock self,
        slog: &Log<<D as Dispatch>::WriteOperation>,
        _op: <D as Dispatch>::WriteOperation,
        idx: ReplicaToken,
        combiner_lock: CombinerLock<'lock, D>,
    ) -> Result<<D as Dispatch>::Response, ReplicaError<D>> {
        self.combine(slog, combiner_lock)?;
        self.get_response(slog, idx.tid())
    }

    pub fn execute<'rop>(
        &self,
        slog: &Log<<D as Dispatch>::WriteOperation>,
        op: <D as Dispatch>::ReadOperation<'rop>,
        idx: ReplicaToken,
    ) -> Result<
        <D as Dispatch>::Response,
        (ReplicaError<D>, <D as Dispatch>::ReadOperation<'rop>),
    > {
        let ctail = slog.get_ctail();
        while !slog.is_replica_synced_for_reads(&self.log_tkn, ctail) {
            if let Err(e) = self.try_combine(slog) {
                return Err((e, op));
            }
            spin_loop();
            #[cfg(loom)]
            loom::thread::yield_now();
        }

        return Ok(self.data.read(idx.tid() - 1).dispatch(op));
    }

    pub fn execute_locked<'rop, 'lock>(
        &'lock self,
        slog: &Log<<D as Dispatch>::WriteOperation>,
        op: <D as Dispatch>::ReadOperation<'rop>,
        idx: ReplicaToken,
        combiner_lock: CombinerLock<'lock, D>,
    ) -> Result<
        <D as Dispatch>::Response,
        (ReplicaError<D>, <D as Dispatch>::ReadOperation<'rop>),
    > {
        let ctail = slog.get_ctail();
        if !slog.is_replica_synced_for_reads(&self.log_tkn, ctail) {
            if let Err(e) = self.combine(slog, combiner_lock) {
                return Err((e, op));
            }
        }
        assert!(slog.is_replica_synced_for_reads(&self.log_tkn, ctail));
        while !slog.is_replica_synced_for_reads(&self.log_tkn, ctail) {
            if let Err(e) = self.try_combine(slog) {
                return Err((e, op));
            }
            spin_loop();
            #[cfg(loom)]
            loom::thread::yield_now();
        }

        Ok(self.data.read(idx.tid() - 1).dispatch(op))
    }

    pub(crate) fn get_response(
        &self,
        slog: &Log<<D as Dispatch>::WriteOperation>,
        idx: usize,
    ) -> Result<<D as Dispatch>::Response, ReplicaError<D>> {
        let mut iter = 0;
        let interval = if cfg!(loom) { 1 } else { 1 << 29 };

        loop {
            let r = self.contexts[idx - 1].res();
            if let Some(resp) = r {
                return Ok(resp);
            }

            iter += 1;

            #[cfg(loom)]
            loom::thread::yield_now();

            if iter == interval {
                self.try_combine(slog)?;
                iter = 0;
            }
        }
    }

    #[doc(hidden)]
    pub fn verify<F: FnMut(&D)>(
        &self,
        slog: &Log<<D as Dispatch>::WriteOperation>,
        mut v: F,
    ) {
        while self.combiner.compare_exchange_weak(
            0,
            MAX_THREADS_PER_REPLICA + 2,
            Ordering::Acquire,
            Ordering::Acquire,
        ) != Ok(0)
        {
            spin_loop();
            #[cfg(loom)]
            loom::thread::yield_now();
        }

        let mut data = self.data.write(self.next.load(Ordering::Relaxed));
        let mut f = |o: <D as Dispatch>::WriteOperation, _mine: bool| {
            data.dispatch_mut(o);
        };

        slog.exec(&self.log_tkn, &mut f);

        v(&data);

        self.combiner.store(0, Ordering::Release);
    }

    pub fn sync(&self, slog: &Log<<D as Dispatch>::WriteOperation>) {
        let ctail = slog.get_ctail();
        while !slog.is_replica_synced_for_reads(&self.log_tkn, ctail) {
            self.try_sync(slog);
            spin_loop();
            #[cfg(loom)]
            loom::thread::yield_now();
        }
    }

    #[inline(always)]
    pub(crate) fn try_sync(&self, slog: &Log<<D as Dispatch>::WriteOperation>) {
        if let Some(_combiner_lock) = self.acquire_combiner_lock() {
            self.exec(slog);
        }
    }

    #[inline(always)]
    fn make_pending(
        &self,
        op: <D as Dispatch>::WriteOperation,
        idx: usize,
    ) -> bool {
        self.contexts[idx - 1].enqueue(op, ())
    }

    #[inline(always)]
    fn acquire_combiner_lock(&self) -> Option<CombinerLock<D>> {
        for _ in 0..4 {
            if self.combiner.load(Ordering::Relaxed) != 0 {
                #[cfg(loom)]
                loom::thread::yield_now();
                return None;
            }
        }

        if self.combiner.compare_exchange_weak(
            0,
            1,
            Ordering::Acquire,
            Ordering::Acquire,
        ) != Ok(0)
        {
            #[cfg(loom)]
            loom::thread::yield_now();
            None
        } else {
            unsafe { Some(CombinerLock::new(self)) }
        }
    }

    fn try_combine<'r>(
        &'r self,
        slog: &Log<<D as Dispatch>::WriteOperation>,
    ) -> Result<(), ReplicaError<D>> {
        if let Some(combiner_lock) = self.acquire_combiner_lock() {
            self.combine(slog, combiner_lock)?;
            Ok(())
        } else {
            #[cfg(loom)]
            loom::thread::yield_now();
            Ok(())
        }
    }

    #[inline(always)]
    fn exec(&self, slog: &Log<<D as Dispatch>::WriteOperation>) {
        let next = self.next.load(Ordering::Relaxed);
        {
            let mut data = self.data.write(next);
            let mut f = |o: <D as Dispatch>::WriteOperation, mine: bool| {
                let _resp = data.dispatch_mut(o);
                if mine {
                    panic!("Ups -- we just lost a result?");
                }
            };
            slog.exec(&self.log_tkn, &mut f);
        }
    }

    #[inline(always)]
    fn collect_thread_ops(
        &self,
        buffer: &mut Vec<D::WriteOperation>,
        operations: &mut [usize],
    ) {
        let num_registered_threads = self.next.load(Ordering::Relaxed);

        for i in 1..num_registered_threads {
            let ctxt_iter = self.contexts[i - 1].iter();
            operations[i - 1] = ctxt_iter.len();
            buffer.extend(ctxt_iter.map(|op| op.0));
        }
    }

    #[inline(always)]
    pub(crate) fn combine<'r>(
        &'r self,
        slog: &Log<<D as Dispatch>::WriteOperation>,
        combiner_lock: CombinerLock<'r, D>,
    ) -> Result<(), ReplicaError<D>> {
        let num_registered_threads = self.next.load(Ordering::Relaxed);
        let mut results = self.result.borrow_mut();
        let mut buffer = self.buffer.borrow_mut();
        let mut operations = self.inflight.borrow_mut();
        results.clear();
        buffer.clear();

        self.collect_thread_ops(&mut buffer, operations.as_mut_slice());

        let res = {
            let mut data = self.data.write(num_registered_threads);
            let f = |o: <D as Dispatch>::WriteOperation, mine: bool| {
                #[cfg(not(loom))]
                let resp = data.dispatch_mut(o);
                #[cfg(loom)]
                let resp = data.dispatch_mut(o);
                if mine {
                    results.push(resp);
                }
            };
            match slog.append(&buffer, &self.log_tkn, f) {
                Ok(None) => Ok(()),
                Ok(Some(r)) => Err(ReplicaError::GcFailed(r)),
                Err(r) => {
                    return Err(ReplicaError::NoLogSpace(r, combiner_lock));
                }
            }
        };

        {
            let mut data = self.data.write(num_registered_threads);
            let mut f = |o: <D as Dispatch>::WriteOperation, mine: bool| {
                let resp = data.dispatch_mut(o);
                if mine {
                    results.push(resp)
                }
            };
            slog.exec(&self.log_tkn, &mut f);
        }

        let (mut s, mut f) = (0, 0);
        for i in 1..num_registered_threads {
            if operations[i - 1] == 0 {
                continue;
            };

            f += operations[i - 1];
            self.contexts[i - 1].enqueue_resps(&results[s..f]);
            s += operations[i - 1];
            operations[i - 1] = 0;
        }

        res
    }
}

#[cfg(test)]
pub(crate) mod test {
    extern crate std;

    use super::*;
    use std::vec;

    #[derive(Default)]
    pub(crate) struct Data {
        pub(crate) junk: u64,
    }

    impl Dispatch for Data {
        type ReadOperation<'rop> = u64;
        type WriteOperation = u64;
        type Response = Result<u64, ()>;

        fn dispatch<'rop>(
            &self,
            _op: Self::ReadOperation<'rop>,
        ) -> Self::Response {
            Ok(self.junk)
        }

        fn dispatch_mut(
            &mut self,
            _op: Self::WriteOperation,
        ) -> Self::Response {
            self.junk += 1;
            return Ok(107);
        }
    }

    #[test]
    fn test_replica_create() {
        let slog =
            Log::<<Data as Dispatch>::WriteOperation>::new_with_bytes(1024, ());
        let lt = slog.register().unwrap();
        let repl = Replica::<Data>::new(lt);
        assert_eq!(repl.combiner.load(Ordering::SeqCst), 0);
        assert_eq!(repl.next.load(Ordering::SeqCst), 1);
        assert_eq!(repl.contexts.len(), MAX_THREADS_PER_REPLICA);
        assert_eq!(
            repl.buffer.borrow().capacity(),
            MAX_THREADS_PER_REPLICA
                * Context::<u64, Result<u64, ()>>::batch_size()
        );
        assert_eq!(repl.inflight.borrow().len(), MAX_THREADS_PER_REPLICA);
        assert_eq!(
            repl.result.borrow().capacity(),
            MAX_THREADS_PER_REPLICA
                * Context::<u64, Result<u64, ()>>::batch_size()
        );
        assert_eq!(repl.data.read(0).junk, 0);
    }

    #[test]
    fn test_replica_register() {
        let slog =
            Log::<<Data as Dispatch>::WriteOperation>::new_with_bytes(1024, ());
        let lt = slog.register().unwrap();
        let repl = Replica::<Data>::new(lt);
        assert_eq!(repl.register(), Some(ReplicaToken(1)));
        assert_eq!(repl.next.load(Ordering::SeqCst), 2);
        repl.next.store(17, Ordering::SeqCst);
        assert_eq!(repl.register(), Some(ReplicaToken(17)));
        assert_eq!(repl.next.load(Ordering::SeqCst), 18);
    }

    #[test]
    fn test_replica_register_none() {
        let slog =
            Log::<<Data as Dispatch>::WriteOperation>::new_with_bytes(1024, ());
        let lt = slog.register().unwrap();
        let repl = Replica::<Data>::new(lt);
        repl.next
            .store(MAX_THREADS_PER_REPLICA + 1, Ordering::SeqCst);
        assert!(repl.register().is_none());
    }

    #[test]
    fn test_replica_make_pending() {
        let slog =
            Log::<<Data as Dispatch>::WriteOperation>::new_with_bytes(1024, ());
        let lt = slog.register().unwrap();
        let repl = Replica::<Data>::new(lt);
        let mut o = vec![];
        assert!(repl.make_pending(121, 8));
        let ctxt_iter = repl.contexts[7].iter();
        assert_eq!(ctxt_iter.len(), 1);
        o.extend(ctxt_iter.map(|o| o.0));
        assert_eq!(o.len(), 1);
        assert_eq!(o[0], 121);
    }

    #[test]
    fn test_replica_make_pending_false() {
        let slog =
            Log::<<Data as Dispatch>::WriteOperation>::new_with_bytes(1024, ());
        let lt = slog.register().unwrap();
        let repl = Replica::<Data>::new(lt);
        for _i in 0..Context::<u64, Result<u64, ()>>::batch_size() {
            assert!(repl.make_pending(121, 1))
        }

        assert!(!repl.make_pending(11, 1));
    }

    #[test]
    fn test_replica_try_combine() {
        let slog = Log::<<Data as Dispatch>::WriteOperation>::default();
        let lt = slog.register().unwrap();
        let repl = Replica::<Data>::new(lt);
        let _idx = repl.register();

        repl.make_pending(121, 1);
        assert!(repl.try_combine(&slog).is_ok());

        assert_eq!(repl.combiner.load(Ordering::SeqCst), 0);
        assert_eq!(repl.data.read(0).junk, 1);
        assert_eq!(repl.contexts[0].res(), Some(Ok(107)));
    }

    #[test]
    fn test_replica_try_combine_pending() {
        let slog = Log::<<Data as Dispatch>::WriteOperation>::default();
        let lt = slog.register().unwrap();
        let repl = Replica::<Data>::new(lt);

        repl.next.store(9, Ordering::SeqCst);
        repl.make_pending(121, 8);
        assert!(repl.try_combine(&slog).is_ok());

        assert_eq!(repl.data.read(0).junk, 1);
        assert_eq!(repl.contexts[7].res(), Some(Ok(107)));
    }

    #[test]
    fn test_replica_try_combine_fail() {
        let slog =
            Log::<<Data as Dispatch>::WriteOperation>::new_with_bytes(1024, ());
        let lt = slog.register().unwrap();
        let repl = Replica::<Data>::new(lt);

        repl.next.store(9, Ordering::SeqCst);
        repl.combiner.store(8, Ordering::SeqCst);
        repl.make_pending(121, 1);
        assert!(repl.try_combine(&slog).is_ok());

        assert_eq!(repl.data.read(0).junk, 0);
        assert_eq!(repl.contexts[0].res(), None);
    }

    #[test]
    fn test_replica_execute_combine() {
        let slog = Log::<<Data as Dispatch>::WriteOperation>::default();
        let lt = slog.register().unwrap();
        let repl = Replica::<Data>::new(lt);
        let idx = repl.register().unwrap();

        assert_eq!(Ok(107), repl.execute_mut(&slog, 121, idx).unwrap());
        assert_eq!(1, repl.data.read(0).junk);
    }

    #[test]
    fn test_replica_get_response() {
        let slog = Log::<<Data as Dispatch>::WriteOperation>::default();
        let lt = slog.register().unwrap();
        let repl = Replica::<Data>::new(lt);
        let _idx = repl.register();

        repl.make_pending(121, 1);

        assert_eq!(repl.get_response(&slog, 1).unwrap(), Ok(107));
    }

    #[test]
    fn test_replica_execute() {
        let slog = Log::<<Data as Dispatch>::WriteOperation>::default();
        let lt = slog.register().unwrap();
        let repl = Replica::<Data>::new(lt);
        let idx = repl.register().expect("Failed to register with replica.");

        assert_eq!(Ok(107), repl.execute_mut(&slog, 121, idx).unwrap());
        assert_eq!(Ok(1), repl.execute(&slog, 11, idx).unwrap());
    }

    #[test]
    fn test_replica_execute_not_synced() {
        let slog = Log::<<Data as Dispatch>::WriteOperation>::default();
        let lt = slog.register().unwrap();
        let repl = Replica::<Data>::new(lt);

        let lt = slog.register().unwrap();
        let o = [121, 212];
        assert!(slog.append(&o, &lt, |_o, _mine| {}).is_ok());
        slog.exec(&lt, &mut |_o, _mine| {});

        let t1 = repl.register().expect("Failed to register with replica.");
        assert_eq!(Ok(2), repl.execute(&slog, 11, t1).unwrap());
    }
}
