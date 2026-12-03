// Copyright © 2019-2022 VMware, Inc. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0 OR MIT

//! Node-Replication (NR) creates linearizable NUMA-aware concurrent data
//! structures from black-box sequential data structures.
//!
//! NR replicates the sequential data structure on each NUMA node and uses an
//! operation log to maintain consistency between the replicas. Each replica
//! benefits from read concurrency using a readers-writer lock and from write
//! concurrency using a technique called flat combining. In a nutshell, flat
//! combining batches operations from multiple threads to be executed by a
//! single thread (the combiner). This thread also appends the batched
//! operations to the log; other replicas read the log to update their internal
//! states with the new operations.
//!
//! # How does it work
//! To replicate a single-threaded data structure, one needs to implement the
//! [`Dispatch`] trait for it. The following snippet implements [`Dispatch`] for
//! `HashMap` as an example. The full example (using [`NodeReplicated`] and
//! [`Dispatch`] can be found in the
//! [examples](https://github.com/vmware/node-replication/tree/master/nr/examples/hashmap.rs)
//! folder.
//!
//! ```
//! #![feature(generic_associated_types)]
//! use node_replication::bulk_nr::Dispatch;
//! use std::collections::HashMap;
//!
//! /// The node-replicated hashmap uses a std hashmap internally.
//! pub struct NrHashMap {
//!    storage: HashMap<u64, u64>,
//! }
//!
//! /// We support a mutable put operation on the hashmap.
//! #[derive(Debug, PartialEq, Clone)]
//! pub enum Modify {
//!    Put(u64, u64),
//! }
//!
//! /// We support an immutable read operation to lookup a key from the hashmap.
//! #[derive(Debug, PartialEq, Clone)]
//! pub enum Access {
//!    Get(u64),
//! }
//!
//! /// The Dispatch traits executes `ReadOperation` (our Access enum)
//! /// and `WriteOperation` (our Modify enum) against the replicated
//! /// data-structure.
//! impl Dispatch for NrHashMap {
//!    type ReadOperation<'rop> = Access;
//!    type WriteOperation = Modify;
//!    type Response = Option<u64>;
//!
//!    /// The `dispatch` function applies the immutable operations.
//!    fn dispatch<'rop>(&self, op: Self::ReadOperation<'rop>) -> Self::Response {
//!        match op {
//!            Access::Get(key) => self.storage.get(&key).map(|v| *v),
//!        }
//!    }
//!
//!    /// The `dispatch_mut` function applies the mutable operations.
//!    fn dispatch_mut(
//!        &mut self,
//!        op: Self::WriteOperation,
//!    ) -> Self::Response {
//!        match op {
//!            Modify::Put(key, value) => self.storage.insert(key, value),
//!        }
//!    }
//! }
//! ```

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt::Debug;
use core::marker::Sync;
use core::num::NonZeroUsize;
#[cfg(feature = "async")]
use reusable_box::ReusableBoxFuture;

use arrayvec::ArrayVec;

mod context;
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

pub use log::{Log, MAX_REPLICAS_PER_LOG};
pub use replica::{
    CombinerLock, Replica, ReplicaError, ReplicaId, ReplicaToken,
};

pub trait Dispatch {
    #[cfg(not(feature = "async"))]
    type ReadOperation<'a>: Sized;
    #[cfg(feature = "async")]
    type ReadOperation<'a>: Sized + Send;

    type WriteOperation: Sized + Clone + PartialEq + Send;

    type Response: Sized + Clone;

    fn dispatch(&self, op: Self::ReadOperation<'_>) -> Self::Response;

    fn dispatch_mut(&mut self, op: Self::WriteOperation) -> Self::Response;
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
    fn new(af_change_fn: Box<AffinityChangeFn>) -> Self {
        Self { af_change_fn }
    }

    fn switch(&self, rid: ReplicaId) -> AffinityToken<'_> {
        AffinityToken::new(&self.af_change_fn, rid)
    }
}

struct AffinityToken<'f> {
    af_chg_fn: &'f dyn Fn(AffinityChange) -> usize,
    old: usize,
}

impl<'f> AffinityToken<'f> {
    fn new(
        af_chg_fn: &'f dyn Fn(AffinityChange) -> usize,
        rid: ReplicaId,
    ) -> Self {
        let old = af_chg_fn(AffinityChange::Replica(rid));
        Self { af_chg_fn, old }
    }
}

impl<'f> Drop for AffinityToken<'f> {
    fn drop(&mut self) {
        (self.af_chg_fn)(AffinityChange::Revert(self.old));
    }
}

#[derive(Debug)]
pub enum NodeReplicatedError {
    OutOfMemory,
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
    pub fn new(
        num_replicas: NonZeroUsize,
        chg_mem_affinity: impl Fn(AffinityChange) -> usize + Send + Sync + 'static,
    ) -> Result<Self, NodeReplicatedError> {
        Self::with_log_size(
            num_replicas,
            chg_mem_affinity,
            log::DEFAULT_LOG_BYTES,
        )
    }

    pub fn with_log_size(
        num_replicas: NonZeroUsize,
        chg_mem_affinity: impl Fn(AffinityChange) -> usize + Send + Sync + 'static,
        log_size: usize,
    ) -> Result<Self, NodeReplicatedError> {
        assert!(num_replicas.get() < MAX_REPLICAS_PER_LOG);
        let affinity_mngr =
            AffinityManager::new(Box::try_new(chg_mem_affinity)?);
        let log = Log::new_with_bytes(log_size, ());

        let mut replicas = Vec::new();
        replicas.try_reserve(num_replicas.get())?;

        for replica_id in 0..num_replicas.get() {
            let log_token = log
                .register()
                .expect("Succeeds (num_replicas < MAX_REPLICAS_PER_LOG)");

            let r = {
                let _aff_tkn = affinity_mngr.switch(replica_id);
                Box::try_new(Replica::new(log_token))?
            };

            replicas.push(r);
        }

        Ok(NodeReplicated {
            replicas,
            log,
            affinity_mngr,
        })
    }
}

impl<D> NodeReplicated<D>
where
    D: Clone + Dispatch + Sized + Sync,
{
    pub fn with_data(
        _num_replicas: NonZeroUsize,
        _chg_mem_affinity: impl Fn(AffinityChange) -> usize + Send + Sync + 'static,
        _ds: D,
    ) -> Result<Self, NodeReplicatedError> {
        unimplemented!("complete me")
    }
}

impl<D> NodeReplicated<D>
where
    D: Dispatch + Sized + Sync,
{
    pub fn register(&self, replica_id: ReplicaId) -> Option<ThreadToken> {
        if replica_id < self.replicas.len() {
            let rtkn = self.replicas[replica_id].register()?;
            Some(ThreadToken::new(replica_id, rtkn))
        } else {
            None
        }
    }

    fn try_execute_mut<'a>(
        &'a self,
        op: <D as Dispatch>::WriteOperation,
        tkn: ThreadToken,
        cl: Option<CombinerLock<'a, D>>,
    ) -> Result<<D as Dispatch>::Response, ReplicaError<D>> {
        if let Some(combiner_lock) = cl {
            self.replicas[tkn.rid].execute_mut_locked(
                &self.log,
                op,
                tkn.rtkn,
                combiner_lock,
            )
        } else {
            self.replicas[tkn.rid].execute_mut(&self.log, op, tkn.rtkn)
        }
    }

    pub fn execute_mut(
        &self,
        op: <D as Dispatch>::WriteOperation,
        tkn: ThreadToken,
    ) -> <D as Dispatch>::Response {
        enum ResolveOp<'a, D: core::marker::Sync + Dispatch + Sized> {
            Exec(Option<CombinerLock<'a, D>>),
            Sync(ReplicaId),
        }

        let mut q = ArrayVec::<
            ResolveOp<D>,
            { crate::log::MAX_REPLICAS_PER_LOG },
        >::new();
        loop {
            match q.pop().unwrap_or(ResolveOp::Exec(None)) {
                ResolveOp::Exec(cl) => {
                    match self.try_execute_mut(op.clone(), tkn, cl) {
                        Ok(resp) => {
                            assert!(q.is_empty());
                            return resp;
                        }
                        Err(ReplicaError::NoLogSpace(stuck_ridx, cl_acq)) => {
                            assert_ne!(stuck_ridx, tkn.rid);
                            q.push(ResolveOp::Exec(Some(cl_acq)));
                            q.push(ResolveOp::Sync(stuck_ridx));
                        }
                        Err(ReplicaError::GcFailed(stuck_ridx)) => {
                            {
                                assert_ne!(stuck_ridx, tkn.rid);
                                let _aftkn =
                                    self.affinity_mngr.switch(stuck_ridx);
                                self.replicas[stuck_ridx].sync(&self.log);
                            }
                            return self.replicas[tkn.rid]
                                .get_response(&self.log, tkn.rtkn.tid())
                                .expect("GcFailed has to produced a response");
                        }
                    }
                }
                ResolveOp::Sync(ridx) => {
                    debug_assert_ne!(ridx, tkn.rid);
                    let _aftkn = self.affinity_mngr.switch(ridx);
                    self.replicas[ridx].try_sync(&self.log);
                }
            }
        }
    }

    fn try_execute<'a, 'rop>(
        &'a self,
        op: <D as Dispatch>::ReadOperation<'rop>,
        tkn: ThreadToken,
        cl: Option<CombinerLock<'a, D>>,
    ) -> Result<
        <D as Dispatch>::Response,
        (ReplicaError<D>, <D as Dispatch>::ReadOperation<'rop>),
    > {
        if let Some(combiner_lock) = cl {
            self.replicas[tkn.rid].execute_locked(
                &self.log,
                op,
                tkn.rtkn,
                combiner_lock,
            )
        } else {
            self.replicas[tkn.rid].execute(&self.log, op, tkn.rtkn)
        }
    }

    pub fn execute(
        &self,
        op: <D as Dispatch>::ReadOperation<'_>,
        tkn: ThreadToken,
    ) -> <D as Dispatch>::Response {
        enum ResolveOp<'a, 'rop, D: core::marker::Sync + Dispatch + Sized> {
            Exec(Option<CombinerLock<'a, D>>, D::ReadOperation<'rop>),
            Sync(ReplicaId),
        }

        let mut q = ArrayVec::<
            ResolveOp<D>,
            { crate::log::MAX_REPLICAS_PER_LOG },
        >::new();
        q.push(ResolveOp::Exec(None, op));
        loop {
            match q.pop().unwrap() {
                ResolveOp::Exec(cl, op) => {
                    match self.try_execute(op, tkn, cl) {
                        Ok(resp) => {
                            assert!(q.is_empty());
                            return resp;
                        }
                        Err((
                            ReplicaError::NoLogSpace(stuck_ridx, cl_acq),
                            op,
                        )) => {
                            assert!(stuck_ridx != tkn.rid);
                            q.push(ResolveOp::Exec(Some(cl_acq), op));
                            q.push(ResolveOp::Sync(stuck_ridx));
                        }
                        Err((ReplicaError::GcFailed(stuck_ridx), op)) => {
                            assert_ne!(stuck_ridx, tkn.rid);
                            q.push(ResolveOp::Exec(None, op));
                            q.push(ResolveOp::Sync(stuck_ridx));
                        }
                    }
                }
                ResolveOp::Sync(ridx) => {
                    debug_assert_ne!(ridx, tkn.rid);
                    let _aftkn = self.affinity_mngr.switch(ridx);
                    self.replicas[ridx].try_sync(&self.log);
                }
            }
        }
    }

    #[cfg(feature = "async")]
    pub async fn async_execute_mut<'a>(
        &'a self,
        op: <D as Dispatch>::WriteOperation,
        tkn: ThreadToken,
        resp: &mut ReusableBoxFuture<'a, <D as Dispatch>::Response>,
    ) {
        resp.set(async move { self.execute_mut(op, tkn) });
    }

    #[cfg(feature = "async")]
    pub fn async_execute<'a, 'rop: 'a>(
        &'a self,
        op: <D as Dispatch>::ReadOperation<'rop>,
        tkn: ThreadToken,
        resp: &mut ReusableBoxFuture<'a, <D as Dispatch>::Response>,
    ) {
        resp.set(async move { self.execute(op, tkn) });
    }

    #[doc(hidden)]
    pub fn sync(&self, tkn: ThreadToken) {
        self.replicas[tkn.rid].sync(&self.log)
    }
}

#[cfg(feature = "async")]
#[cfg(test)]
mod test {
    use super::replica::test::Data;
    use super::reusable_box::ReusableBoxFuture;
    use super::*;
    use core::num::NonZeroUsize;

    #[tokio::test]
    async fn test_box_reuse() {
        use futures::executor::block_on;

        let replicas = NonZeroUsize::new(1).unwrap();
        let async_ds = NodeReplicated::<Data>::new(replicas, |_ac| 0)
            .expect("Can't create Ds");
        let ttkn = async_ds.register(0).expect("Unable to register with log");

        let op = 0;
        let mut resp: ReusableBoxFuture<<Data as Dispatch>::Response> =
            ReusableBoxFuture::new(async move { Ok(0) });
        async_ds.async_execute_mut(op, ttkn, &mut resp).await;
        let res = block_on(&mut resp).unwrap();
        assert_eq!(res, 107);

        async_ds.async_execute(op, ttkn, &mut resp);
        let res = block_on(resp).unwrap();
        assert_eq!(res, 1);
    }
}
