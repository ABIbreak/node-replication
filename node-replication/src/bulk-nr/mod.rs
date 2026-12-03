// Copyright © 2019-2022 VMware, Inc. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0 OR MIT

//! ```
//! #![feature(generic_associated_types)]
//! use core::num::NonZeroUsize;
//! use node_replication::bulk_nr::{BulkReader, Dispatch, Log, NodeReplicated};
//!
//! #[derive(Default)]
//! struct Counter(u64);
//!
//! impl Dispatch for Counter {
//!     type ReadOperation<'rop> = ();
//!     type WriteOperation = u64;
//!     type Response = u64;
//!
//!     fn dispatch(&self, _op: ()) -> u64 {
//!         self.0
//!     }
//!     fn dispatch_mut(&mut self, op: u64, _bytes: usize, _ls: usize) -> u64 {
//!         self.0 += op;
//!         self.0
//!     }
//!     fn bulk_drain(&mut self, _dcommit: usize, _ring: &BulkReader) {}
//!     fn read_needs(&self, _op: &()) -> Option<usize> {
//!         None
//!     }
//! }
//!
//! let log = Log::<u64>::new_heap(0, 0);
//! let one = NonZeroUsize::new(1).unwrap();
//! let nr = NodeReplicated::<Counter>::new(one, |_| 0, log).unwrap();
//! let t = nr.register(0).unwrap();
//! assert_eq!(nr.execute_mut(5, t), 5);
//! assert_eq!(nr.execute((), t), 5);
//! ```

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::marker::Sync;
use core::num::NonZeroUsize;
#[cfg(not(loom))]
use core::sync::atomic::{AtomicBool, Ordering};
#[cfg(not(loom))]
use core::time::Duration;
#[cfg(feature = "async")]
use reusable_box::ReusableBoxFuture;

mod context;
#[cfg(not(loom))]
mod heartbeat;
pub mod log;
pub mod replica;
#[cfg(feature = "async")]
pub mod reusable_box;

#[cfg(not(loom))]
#[path = "rwlock.rs"]
pub mod rwlock;
#[cfg(loom)]
#[path = "loom_rwlock.rs"]
pub mod rwlock;

pub use log::{
    lines_for, AppendError, BulkReader, BulkWriter, CacheLine, Log, LogInner,
    LogOp, OpEntry, DBATCH_MAX, LINE, MAX_REPLICAS_PER_LOG,
};
pub use replica::{CombinerLock, Replica, ReplicaId, ReplicaToken};

pub trait Dispatch {
    #[cfg(not(feature = "async"))]
    type ReadOperation<'a>: Sized;
    #[cfg(feature = "async")]
    type ReadOperation<'a>: Sized + Send;

    type WriteOperation: Sized + Copy + Send;

    type Response: Sized + Clone;

    fn dispatch(&self, op: Self::ReadOperation<'_>) -> Self::Response;

    fn dispatch_mut(
        &mut self,
        op: Self::WriteOperation,
        bytes: usize,
        line_start: usize,
    ) -> Self::Response;

    fn bulk_drain(&mut self, dcommit: usize, ring: &BulkReader);

    fn read_needs(&self, op: &Self::ReadOperation<'_>) -> Option<usize>;
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ThreadToken {
    rid: ReplicaId,
    rtkn: ReplicaToken,
}

impl ThreadToken {
    #[doc(hidden)]
    pub fn new(rid: ReplicaId, rtkn: ReplicaToken) -> Self {
        Self { rid, rtkn }
    }
}

#[cfg(not(feature = "async"))]
impl !Send for ThreadToken {}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum AffinityChange {
    Replica(ReplicaId),
    Revert(usize),
}

type AffinityChangeFn = dyn Fn(AffinityChange) -> usize + Send + Sync;

struct AffinityManager {
    af_change_fn: Box<AffinityChangeFn>,
}

impl AffinityManager {
    fn switch(&self, rid: ReplicaId) -> AffinityToken<'_> {
        let old = (self.af_change_fn)(AffinityChange::Replica(rid));
        AffinityToken {
            af_chg_fn: &self.af_change_fn,
            old,
        }
    }
}

struct AffinityToken<'f> {
    af_chg_fn: &'f dyn Fn(AffinityChange) -> usize,
    old: usize,
}

impl<'f> Drop for AffinityToken<'f> {
    fn drop(&mut self) {
        (self.af_chg_fn)(AffinityChange::Revert(self.old));
    }
}

#[derive(Debug)]
pub enum NodeReplicatedError {
    OutOfMemory,
    NoReplicaSlot,
}

impl From<core::alloc::AllocError> for NodeReplicatedError {
    fn from(_: core::alloc::AllocError) -> Self {
        NodeReplicatedError::OutOfMemory
    }
}

impl From<alloc::collections::TryReserveError> for NodeReplicatedError {
    fn from(_: alloc::collections::TryReserveError) -> Self {
        NodeReplicatedError::OutOfMemory
    }
}

pub struct NodeReplicated<D: Dispatch + Sync> {
    log: Log<D::WriteOperation>,
    replicas: Vec<Box<Replica<D>>>,
    affinity_mngr: AffinityManager,
}

impl<D> NodeReplicated<D>
where
    D: Default + Dispatch + Sized + Sync,
{
    pub fn new<F>(
        num_replicas: NonZeroUsize,
        chg_mem_affinity: F,
        log: Log<D::WriteOperation>,
    ) -> Result<Self, NodeReplicatedError>
    where
        F: Fn(AffinityChange) -> usize + Send + Sync + 'static,
    {
        assert!(num_replicas.get() <= MAX_REPLICAS_PER_LOG);
        let affinity_mngr = AffinityManager {
            af_change_fn: Box::try_new(chg_mem_affinity)?,
        };
        let mut replicas = Vec::new();
        replicas.try_reserve(num_replicas.get())?;
        for replica_id in 0..num_replicas.get() {
            let tkn =
                log.register().ok_or(NodeReplicatedError::NoReplicaSlot)?;
            let r = {
                let _aff = affinity_mngr.switch(replica_id);
                Box::try_new(Replica::new(tkn))?
            };
            replicas.push(r);
        }
        Ok(NodeReplicated {
            log,
            replicas,
            affinity_mngr,
        })
    }

    pub fn attach<F>(
        log: Log<D::WriteOperation>,
        chg_mem_affinity: F,
    ) -> Result<Self, NodeReplicatedError>
    where
        F: Fn(AffinityChange) -> usize + Send + Sync + 'static,
    {
        Self::new(NonZeroUsize::new(1).unwrap(), chg_mem_affinity, log)
    }
}

impl<D> NodeReplicated<D>
where
    D: Dispatch + Sized + Sync,
{
    pub fn register(&self, replica_id: ReplicaId) -> Option<ThreadToken> {
        let r = self.replicas.get(replica_id)?;
        Some(ThreadToken::new(replica_id, r.register()?))
    }

    pub fn log(&self) -> &Log<D::WriteOperation> {
        &self.log
    }

    pub fn num_replicas(&self) -> usize {
        self.replicas.len()
    }

    pub fn node_id(&self, replica_id: ReplicaId) -> usize {
        self.replicas[replica_id].node()
    }

    pub fn execute_mut(
        &self,
        op: D::WriteOperation,
        tkn: ThreadToken,
    ) -> D::Response {
        self.replicas[tkn.rid].execute_mut(&self.log, op, tkn.rtkn)
    }

    pub fn execute_mut_bulk(
        &self,
        op: D::WriteOperation,
        src: &[u8],
        tkn: ThreadToken,
    ) -> D::Response {
        let (r, ls) = self.execute_mut_bulk_begin(op, src.len(), tkn);
        self.execute_mut_bulk_finish(ls, src);
        r
    }

    #[doc(hidden)]
    pub fn execute_mut_bulk_begin(
        &self,
        op: D::WriteOperation,
        bytes: usize,
        tkn: ThreadToken,
    ) -> (D::Response, usize) {
        self.replicas[tkn.rid]
            .execute_mut_bulk_begin(&self.log, op, bytes, tkn.rtkn)
    }

    #[doc(hidden)]
    pub fn execute_mut_bulk_finish(&self, line_start: usize, src: &[u8]) {
        self.log.commit_bulk(line_start, src);
    }

    pub fn execute(
        &self,
        op: <D as Dispatch>::ReadOperation<'_>,
        tkn: ThreadToken,
    ) -> D::Response {
        self.replicas[tkn.rid].execute(&self.log, op, tkn.rtkn)
    }

    /// AI: Blocks until `stop` is set; run it on a thread dedicated to it,
    /// AI: one per node. In cxltmpfs this must not be a thread that services
    /// AI: FUSE requests: it never returns while the mount is up, and the
    /// AI: catch-up syncs it performs would add latency to requests.
    #[cfg(not(loom))]
    pub fn run_heartbeat(&self, stop: &AtomicBool) {
        let inner = self.log.inner();
        let period = match heartbeat::wait_sealed(inner, stop) {
            Some((_, p)) => Duration::from_nanos(p as u64),
            None => return,
        };
        let locals: Vec<usize> =
            self.replicas.iter().map(|r| r.node()).collect();
        let needs: Vec<AtomicBool> =
            locals.iter().map(|_| AtomicBool::new(false)).collect();
        let worker = std::thread::current();
        let quit = AtomicBool::new(false);
        std::thread::scope(|s| {
            s.spawn(|| heartbeat::run(inner, &locals, &needs, &worker, &quit));
            let _quit = heartbeat::StopOnDrop(&quit);
            while !stop.load(Ordering::Acquire) {
                std::thread::park_timeout(period);
                for (rid, n) in needs.iter().enumerate() {
                    if n.swap(false, Ordering::AcqRel) {
                        let _aff = self.affinity_mngr.switch(rid);
                        self.replicas[rid].try_sync(&self.log);
                    }
                }
            }
        });
    }

    #[cfg(feature = "async")]
    pub async fn async_execute_mut<'a>(
        &'a self,
        op: D::WriteOperation,
        tkn: ThreadToken,
        resp: &mut ReusableBoxFuture<'a, D::Response>,
    ) {
        resp.set(async move { self.execute_mut(op, tkn) });
    }

    #[cfg(feature = "async")]
    pub fn async_execute<'a, 'rop: 'a>(
        &'a self,
        op: <D as Dispatch>::ReadOperation<'rop>,
        tkn: ThreadToken,
        resp: &mut ReusableBoxFuture<'a, D::Response>,
    ) {
        resp.set(async move { self.execute(op, tkn) });
    }

    #[doc(hidden)]
    pub fn sync(&self, tkn: ThreadToken) {
        self.replicas[tkn.rid].sync(&self.log)
    }

    #[doc(hidden)]
    pub fn verify<F: FnMut(&D)>(&self, replica_id: ReplicaId, v: F) {
        self.replicas[replica_id].verify(&self.log, v)
    }
}

#[cfg(all(feature = "async", test, not(loom)))]
mod test {
    use super::replica::test::Data;
    use super::reusable_box::ReusableBoxFuture;
    use super::*;

    #[tokio::test]
    async fn test_box_reuse() {
        use futures::executor::block_on;

        let replicas = NonZeroUsize::new(1).unwrap();
        let log = Log::new_heap(0, 0);
        let ds = NodeReplicated::<Data>::new(replicas, |_ac| 0, log).unwrap();
        let ttkn = ds.register(0).expect("Unable to register with log");

        let mut resp: ReusableBoxFuture<<Data as Dispatch>::Response> =
            ReusableBoxFuture::new(async move { Ok(0) });
        ds.async_execute_mut(0, ttkn, &mut resp).await;
        assert_eq!(block_on(&mut resp).unwrap(), 107);

        ds.async_execute(0, ttkn, &mut resp);
        assert_eq!(block_on(resp).unwrap(), 1);
    }
}
