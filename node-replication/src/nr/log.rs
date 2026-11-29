// Copyright © 2019-2022 VMware, Inc. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0 OR MIT

//! Contains the shared Log, in a nutshell it's a multi-producer, multi-consumer
//! circular-buffer.

use core::sync::atomic::Ordering;

pub use crate::log::LogToken;
pub use crate::log::DEFAULT_LOG_BYTES;
pub use crate::log::MAX_REPLICAS_PER_LOG;

pub use crate::log::GC_FROM_HEAD;

pub use crate::log::WARN_THRESHOLD;

pub use super::bulk::{lines_for, Bulk, FlushMode, LogPos, Meta, LINE};

pub type Log<T> = crate::log::Log<T, Bulk, Meta>;

impl<T> Log<T>
where
    T: Sized + Clone,
{
    /// Inserts a slice of operations into the log.
    ///
    /// # Example
    ///
    /// ```
    /// use node_replication::nr::Log;
    ///
    /// // Operation type that will go onto the log.
    /// #[derive(Clone)]
    /// enum Operation {
    ///     Read,
    ///     Write(u64),
    /// }
    ///
    /// let l = Log::<Operation>::new_with_bytes(
    ///     1 * 1024 * 1024,
    ///     Default::default(),
    /// );
    /// let idx = l.register().expect("Failed to register with the Log.");
    ///
    /// // The set of operations we would like to append. The order will
    /// // be preserved by the interface.
    /// let ops = [Operation::Write(100), Operation::Read];
    ///
    /// // `append()` might have to garbage collect the log. When doing so,
    /// // it might encounter operations added in by another replica/thread.
    /// // This closure allows us to consume those operations. `mine` identifies
    /// // if it was 'our` replica that added in those operations.
    /// let f = |op: Operation, mine: bool| {
    ///     match(op) {
    ///         Operation::Read => println!("Read by me? {}", mine),
    ///         Operation::Write(x) => println!("Write({}) by me? {}", x, mine),
    ///     }
    /// };
    ///
    /// // Append the operations. These operations will be marked with `idx`,
    /// // and will be linearized at the tail of the log.
    /// l.append(&ops, &idx, f);
    /// ```
    ///
    /// If there isn't enough space to perform the append, this method busy for
    /// a while waits to see if it can advance the head. Accepts a replica
    /// `idx`; all appended operations/entries will be marked with this
    /// replica-identifier. Also accepts a closure `s`; when waiting for GC,
    /// this closure is passed into exec() to ensure that this replica does'nt
    /// cause a deadlock.
    ///
    /// # Returns
    /// This will return Ok if all `ops` were successfully appended to the log.
    /// It might return `Ok(Some(usize))` if all operations were added, but we
    /// couldn't run GC after adding the ops (`usize` indicating which replica
    /// we're waiting for). This will return `Err(usize)` if the append failed
    /// because we waited too long for the replica indicated by the `usize`.
    ///
    /// # Note
    /// Documentation for this function is hidden since `append` is currently
    /// not intended as a public interface. It is marked as public due to being
    /// used by the benchmarking code.
    #[inline(always)]
    #[doc(hidden)]
    pub fn append<F: FnMut(T, bool)>(
        &self,
        ops: &[T],
        idx: &LogToken,
        mut s: F,
    ) -> Result<Option<usize>, usize> {
        self.append_with(ops, idx, |_| 0, |o, mine, _| s(o, mine))
    }

    /// AI: Like `append`, but reserves `bulk_len(op)` bytes of whole cache
    /// AI: lines in the bulk ring for each operation, in log order. Entries
    /// AI: without bulk data are complete as soon as they are appended; the
    /// AI: others once `complete` is called for them. Reserving bulk space
    /// AI: requires that a single replica appends.
    #[inline(always)]
    #[doc(hidden)]
    pub fn append_with<B: Fn(&T) -> usize, F: FnMut(T, bool, LogPos)>(
        &self,
        ops: &[T],
        idx: &LogToken,
        bulk_len: B,
        mut s: F,
    ) -> Result<Option<usize>, usize> {
        let nops = ops.len();
        let mut iteration = 1;
        let mut waitgc = 1;

        // Keep trying to reserve entries and add operations to the log until
        // we succeed in doing so.
        loop {
            if iteration % WARN_THRESHOLD == 0 {
                let (min_replica_idx, _min_local_tail) = self.find_min_tail();
                warn!(
                    "append(ops.len()={}, {}) takes too many iterations ({}) to complete (waiting for {})...",
                    ops.len(),
                    idx.0,
                    iteration,
                    min_replica_idx,
                );
                return Err(min_replica_idx);
            }
            iteration += 1;

            let tail = self.tail.load(Ordering::Relaxed);
            let head = self.head.load(Ordering::Relaxed);

            // If there are fewer than `GC_FROM_HEAD` entries on the log, then just
            // try again. The replica that reserved entry (h + self.slog.len() - GC_FROM_HEAD)
            // is currently trying to advance the head of the log. Keep refreshing the
            // replica against the log to make sure that it isn't deadlocking GC.
            if tail > head + self.slog.len() - GC_FROM_HEAD {
                if waitgc % WARN_THRESHOLD == 0 {
                    warn!(
                        "append(ops.len()={}, {}) takes too many iterations ({}) waiting for gc...",
                        ops.len(),
                        idx.0,
                        waitgc,
                    );
                    let (min_replica_idx, _min_local_tail) = self.find_min_tail();
                    return Err(min_replica_idx);
                }
                waitgc += 1;
                self.exec_at(idx, &mut s);
                self.advance_head(idx, &mut s)?;

                #[cfg(loom)]
                loom::thread::yield_now();
                continue;
            }

            let start = self.metadata.alloc.load(Ordering::Relaxed);
            let mut end = start;
            for op in ops {
                let n = lines_for(bulk_len(op));
                if n > 0 {
                    assert!(n <= self.metadata.lines(), "bulk ring too small");
                    end = self.metadata.fit(end, n) + n as u64;
                }
            }
            let floor = self.bulk_floor();
            if end != start
                && floor != start
                && end - floor > self.metadata.lines() as u64
            {
                if waitgc % WARN_THRESHOLD == 0 {
                    let (min_replica_idx, _min_local_tail) =
                        self.find_min_tail();
                    return Err(min_replica_idx);
                }
                waitgc += 1;
                self.exec_at(idx, &mut s);
                continue;
            }

            // If on adding in the above entries there would be fewer than `GC_FROM_HEAD`
            // entries left on the log, then we need to advance the head of the log.
            let mut advance = false;
            if tail + nops > head + self.slog.len() - GC_FROM_HEAD {
                advance = true
            };

            // Try reserving slots for the operations. If that fails, then restart
            // from the beginning of this loop.
            if self.tail.compare_exchange_weak(
                tail,
                tail + nops,
                Ordering::Acquire,
                Ordering::Acquire,
            ) != Ok(tail)
            {
                continue;
            };

            // Successfully reserved entries on the shared log. Add the operations in.
            let mut at = start;
            for (i, op) in ops.iter().enumerate().take(nops) {
                let e = self.slog[self.index(tail + i)].as_ptr();
                let len = bulk_len(op);
                let n = lines_for(len);
                let pos = match n {
                    0 => at,
                    _ => self.metadata.fit(at, n),
                };
                at = pos + n as u64;
                let mut m = self.lmasks[idx.0 - 1].get();

                // This entry was just reserved so it should be dead (!= m). However, if
                // the log has wrapped around, then the alive mask has flipped. In this
                // case, we flip the mask we were originally going to write into the
                // allocated entry. We cannot flip lmasks[idx - 1] because this replica
                // might still need to execute a few entries before the wrap around.
                if unsafe { (*e).alivef.load(Ordering::Relaxed) == m } {
                    m = !m;
                }

                unsafe { (*e).operation = Some(op.clone()) };
                unsafe { (*e).replica = idx.0 };
                unsafe { (*e).metadata.bulk_pos = pos };
                unsafe { (*e).metadata.bulk_len = len };
                if len == 0 {
                    unsafe {
                        (*e).metadata
                            .done
                            .store(tail + i + 1, Ordering::Release)
                    };
                }
                unsafe { (*e).alivef.store(m, Ordering::Release) };
            }
            if at != start {
                self.metadata.alloc.store(at, Ordering::Relaxed);
            }

            // If needed, advance the head of the log forward to make room on the log.
            return if advance {
                // If `advance_head()` fails to advance it will return the
                // replica we're waiting for as an error. If a client calls
                // `combine()` this isn't considered an error as we have
                // succesfully applied the operations. But, we should still make
                // sure to eventually `unstuck` the replica we waited for, so
                // we transform the error to an Ok(Option<usize>) to convey this
                // information to clients.
                match self.advance_head(idx, &mut s) {
                    Ok(_) => Ok(None),
                    Err(min_replica_idx) => Ok(Some(min_replica_idx)),
                }
            } else {
                Ok(None)
            };
        }
    }

    /// Executes a passed in closure (`d`) on all operations starting from a
    /// replica's local tail on the shared log. The replica is identified
    /// through an `idx` passed in as an argument.
    ///
    /// The passed in closure is expected to accept two arguments: The operation
    /// from the shared log to be executed and a bool that's true only if the
    /// operation was issued originally on this replica.
    ///
    /// # Example
    ///
    /// (Example ignored for lack of access to `exec` in doctests.)
    ///
    /// ```ignore
    /// use node_replication::nr::Log;
    ///
    /// // Operation type that will go onto the log.
    /// #[derive(Clone)]
    /// enum Operation {
    ///     Read,
    ///     Write(u64),
    /// }
    ///
    /// let l = Log::<Operation>::new_with_bytes(
    ///     1 * 1024 * 1024,
    ///     Default::default(),
    /// );
    /// let idx = l.register().expect("Failed to register with the Log.");
    /// let ops = [Operation::Write(100), Operation::Read];
    ///
    /// let f = |op: Operation, mine: bool| {
    ///     match(op) {
    ///         Operation::Read => println!("Read by {} me?", mine),
    ///         Operation::Write(x) => println!("Write({}) by me? {}", x, mine),
    ///     }
    /// };
    /// l.append(&ops, &idx, f);
    ///
    /// // This closure is executed on every operation appended to the
    /// // since the last call to `exec()` by this replica/thread.
    /// let mut d = 0;
    /// let mut g = |op: Operation, mine: bool| {
    ///     match(op) {
    ///         // The write happened before the read.
    ///         Operation::Read => assert_eq!(100, d),
    ///         Operation::Write(x) => d += 100,
    ///     }
    /// };
    /// l.exec(&idx, &mut g);
    /// ```
    #[inline(always)]
    pub(crate) fn exec<F: FnMut(T, bool)>(&self, idx: &LogToken, d: &mut F) {
        self.exec_at(idx, &mut |o, mine, _| d(o, mine))
    }

    /// AI: Like `exec`, but also passes each entry's position.
    #[inline(always)]
    pub(crate) fn exec_at<F: FnMut(T, bool, LogPos)>(
        &self,
        idx: &LogToken,
        d: &mut F,
    ) {
        // Load the logical log offset from which we must execute operations.
        let ltail = self.ltails[idx.0 - 1].load(Ordering::Relaxed);

        // Check if we have any work to do by comparing our local tail with the log's
        // global tail. If they're equal, then we're done here and can simply return.
        let gtail = self.tail.load(Ordering::Relaxed);
        if ltail == gtail {
            return;
        }

        let h = self.head.load(Ordering::Relaxed);

        // Make sure we're within the shared log. If we aren't, then panic.
        if ltail > gtail || ltail < h {
            panic!("Local tail not within the shared log!")
        };

        // Execute all operations from the passed in offset to the shared log's tail.
        // Check if the entry is live first; we could have a replica that has reserved
        // entries, but not filled them into the log yet.
        for i in ltail..gtail {
            let mut iteration = 1;
            let e = self.slog[self.index(i)].as_ptr();

            while unsafe { (*e).alivef.load(Ordering::Acquire) != self.lmasks[idx.0 - 1].get() } {
                if iteration % WARN_THRESHOLD == 0 {
                    warn!(
                        "alivef not being set for self.index(i={}) = {} (self.lmasks[{}] is {})...",
                        i,
                        self.index(i),
                        idx.0 - 1,
                        self.lmasks[idx.0 - 1].get()
                    );
                }
                iteration += 1;

                #[cfg(loom)]
                loom::thread::yield_now();
            }

            unsafe {
                let at = LogPos {
                    idx: i,
                    bulk_pos: (*e).metadata.bulk_pos,
                    bulk_len: (*e).metadata.bulk_len,
                };
                d(
                    (*e).operation.as_ref().unwrap().clone(),
                    (*e).replica == idx.0,
                    at,
                )
            };

            // Looks like we're going to wrap around now; flip this replica's local mask.
            if self.index(i) == self.slog.len() - 1 {
                self.lmasks[idx.0 - 1].set(!self.lmasks[idx.0 - 1].get());
                //trace!("idx: {} lmask: {}", idx, self.lmasks[idx - 1].get());
            }
        }

        // Update the completed tail after we've executed these operations. Also update
        // this replica's local tail.
        self.ctail.fetch_max(gtail, Ordering::Relaxed);
        self.ltails[idx.0 - 1].store(gtail, Ordering::Release);
    }

    /// Advances the head of the log forward. If a replica has stopped making
    /// progress, then this method will never return. Accepts a closure that is
    /// passed into exec() to ensure that this replica does not deadlock GC.
    #[inline(always)]
    fn advance_head<F: FnMut(T, bool, LogPos)>(
        &self,
        rid: &LogToken,
        mut s: &mut F,
    ) -> Result<(), usize> {
        // Keep looping until we can advance the head and create some free space
        // on the log. If one of the replicas has stopped making progress, then
        // this method might never return.
        let mut iteration = 1;
        loop {
            let global_head = self.head.load(Ordering::Relaxed);
            let f = self.tail.load(Ordering::Relaxed);
            let (min_replica_idx, min_local_tail) = self.find_min_tail();

            // If we cannot advance the head further, then start
            // from the beginning of this loop again. Before doing so, try consuming
            // any new entries on the log to prevent deadlock.
            if min_local_tail == global_head {
                if iteration % WARN_THRESHOLD == 0 {
                    warn!("Spending a long time in `advance_head`, are we starving (min_replica_idx = {})?", min_replica_idx);
                    return Err(min_replica_idx);
                }
                iteration += 1;
                self.exec_at(rid, &mut s);

                #[cfg(loom)]
                loom::thread::yield_now();
                continue;
            }

            // There are entries that can be freed up; update the head offset.
            self.head.store(min_local_tail, Ordering::Relaxed);

            // Make sure that we freed up enough space so that threads waiting for
            // GC in append can make progress. Otherwise, try to make progress again.
            // If we're making progress again, then try consuming entries on the log.
            if f < min_local_tail + self.slog.len() - GC_FROM_HEAD {
                return Ok(());
            } else {
                self.exec_at(rid, &mut s);
            }
        }
    }

    /// AI: The oldest bulk line that some replica may still read.
    fn bulk_floor(&self) -> u64 {
        let (_, min) = self.find_min_tail();
        if min >= self.tail.load(Ordering::Acquire) {
            return self.metadata.alloc.load(Ordering::Relaxed);
        }
        let e = self.slog[self.index(min)].as_ptr();
        unsafe { (*e).metadata.bulk_pos }
    }

    /// AI: The address of bulk line `pos`; an entry's lines are contiguous.
    pub fn bulk_ptr(&self, pos: u64) -> *mut u8 {
        self.metadata.ptr(pos)
    }

    /// AI: Marks the bulk data of entry `idx` complete; flush it first.
    pub fn complete(&self, idx: usize) {
        let e = self.slog[self.index(idx)].as_ptr();
        unsafe { (*e).metadata.done.store(idx + 1, Ordering::Release) };
    }

    /// AI: Whether the bulk data of entry `idx` is complete.
    pub fn is_complete(&self, idx: usize) -> bool {
        let e = self.slog[self.index(idx)].as_ptr();
        unsafe { (*e).metadata.done.load(Ordering::Acquire) == idx + 1 }
    }

    /// AI: Calls `f` on the published entries `[from, to)` until it returns
    /// AI: true, and returns whether it did. The caller keeps those entries
    /// AI: from being reclaimed, e.g. by holding its replica's combiner lock
    /// AI: so that its local tail stays at or below `from`.
    pub fn scan<F: FnMut(&T, LogPos) -> bool>(
        &self,
        from: usize,
        to: usize,
        mut f: F,
    ) -> bool {
        for i in from..to {
            let e = self.slog[self.index(i)].as_ptr();
            let found = unsafe {
                let at = LogPos {
                    idx: i,
                    bulk_pos: (*e).metadata.bulk_pos,
                    bulk_len: (*e).metadata.bulk_len,
                };
                f((*e).operation.as_ref().unwrap(), at)
            };
            if found {
                return true;
            }
        }
        false
    }
}

impl<T> Log<T>
where
    T: Sized + Copy,
{
    /// AI: Bytes needed to place a log of `entries` entries and `bulk_bytes`
    /// AI: of bulk ring (rounded up to whole lines).
    pub fn shm_bytes(entries: usize, bulk_bytes: usize) -> usize {
        Self::bytes_for(entries) + lines_for(bulk_bytes) * LINE
    }

    /// AI: Creates a log with a bulk ring in `mem`; see [`Log::init_in`].
    ///
    /// # Safety
    /// As for [`Log::init_in`], with `mem` valid for [`Log::shm_bytes`].
    pub unsafe fn init_shared(
        mem: *mut u8,
        entries: usize,
        nodes: usize,
        bulk_bytes: usize,
    ) -> &'static Self {
        unsafe {
            let log = Self::init_raw(mem, entries, nodes, Bulk::default());
            let lines =
                mem.add(Self::bytes_for(entries)) as *mut super::bulk::Line;
            let n = lines_for(bulk_bytes);
            for i in 0..n {
                lines.add(i).write(Default::default());
            }
            crate::slots::Slots::place(
                core::ptr::addr_of_mut!((*log).metadata.lines),
                lines,
                n,
            );
            &*log
        }
    }
}

#[cfg(test)]
mod tests {
    // Import std so that we have an allocator for our unit tests.
    extern crate std;

    use super::*;
    use std::sync::Arc;

    // Define operations along with their arguments that go onto the log.
    #[derive(Clone)] // Traits required by the log interface.
    #[derive(Debug, PartialEq)] // Traits required for testing.
    enum Operation {
        Read,
        Write(u64),
        Invalid,
    }

    // Required so that we can unit test Entry.
    impl Default for Operation {
        fn default() -> Operation {
            Operation::Invalid
        }
    }

    // Test that we can correctly append an entry into the log.
    #[test]
    fn test_log_append() {
        let l = Log::<Operation>::default();
        let lt = l.register().unwrap();

        let o = [Operation::Read];
        assert!(l.append(&o, &lt, |_o: Operation, _mine: bool| {}).is_ok());

        assert_eq!(l.head.load(Ordering::Relaxed), 0);
        assert_eq!(l.tail.load(Ordering::Relaxed), 1);
        let slog = l.slog[0].take();
        assert_eq!(slog.operation, Some(Operation::Read));
        assert_eq!(slog.replica, 1);
    }

    // Test that multiple entries can be appended to the log.
    #[test]
    fn test_log_append_multiple() {
        let l = Log::<Operation>::default();
        let lt = l.register().unwrap();

        let o = [Operation::Read, Operation::Write(119)];
        assert!(l.append(&o, &lt, |_o: Operation, _mine: bool| {}).is_ok());

        assert_eq!(l.head.load(Ordering::Relaxed), 0);
        assert_eq!(l.tail.load(Ordering::Relaxed), 2);
    }

    // Tests that we can advance the head of the log to the smallest of all replica-local tails.
    #[test]
    fn test_log_advance_head() {
        let l = Log::<Operation>::default();
        let lt = l.register().unwrap();

        l.next.store(5, Ordering::Relaxed);
        l.ltails[0].store(1023, Ordering::Relaxed);
        l.ltails[1].store(224, Ordering::Relaxed);
        l.ltails[2].store(4096, Ordering::Relaxed);
        l.ltails[3].store(799, Ordering::Relaxed);

        assert!(l
            .advance_head(
                &lt,
                &mut |_o: Operation, _mine: bool, _at: LogPos| {}
            )
            .is_ok());
        assert_eq!(l.head.load(Ordering::Relaxed), 224);
    }

    // Tests that the head of the log is advanced when we're close to filling up the entire log.
    #[test]
    fn test_log_append_gc() {
        let l = Log::<Operation>::default();
        let lt = l.register().unwrap();

        let o: [Operation; 4] = unsafe {
            let mut a: [Operation; 4] = ::std::mem::MaybeUninit::zeroed().assume_init();
            for i in &mut a[..] {
                ::std::ptr::write(i, Operation::Read);
            }
            a
        };

        l.next.store(2, Ordering::Relaxed);
        l.tail
            .store(l.slog.len() - GC_FROM_HEAD - 1, Ordering::Relaxed);
        l.ltails[0].store(1024, Ordering::Relaxed);
        assert!(l.append(&o, &lt, |_o: Operation, _mine: bool| {}).is_ok());

        assert_eq!(l.head.load(Ordering::Relaxed), 1024);
        assert_eq!(
            l.tail.load(Ordering::Relaxed),
            l.slog.len() - GC_FROM_HEAD + 3
        );
    }

    // Tests that on log wrap around, the local mask stays
    // the same because entries have not been executed yet.
    #[test]
    fn test_log_append_wrap() {
        let l = Log::<Operation>::default();
        let lt = l.register().unwrap();

        let o: [Operation; 1024] = unsafe {
            let mut a: [Operation; 1024] = ::std::mem::MaybeUninit::zeroed().assume_init();
            for i in &mut a[..] {
                ::std::ptr::write(i, Operation::Read);
            }
            a
        };

        l.next.store(2, Ordering::Relaxed);
        l.head.store(2 * 8192, Ordering::Relaxed);
        l.tail.store(l.slog.len() - 10, Ordering::Relaxed);
        assert!(l.append(&o, &lt, |_o: Operation, _mine: bool| {}).is_ok());

        assert_eq!(l.lmasks[0].get(), true);
        assert_eq!(l.tail.load(Ordering::Relaxed), l.slog.len() + 1014);
    }

    // Test that we can execute operations appended to the log.
    #[test]
    fn test_log_exec() {
        let l = Log::<Operation>::default();
        let lt = l.register().unwrap();

        let o = [Operation::Read];
        let mut f = |op: Operation, mine: bool| {
            assert_eq!(op, Operation::Read);
            assert!(mine);
        };

        assert!(l.append(&o, &lt, |_o: Operation, _mine: bool| {}).is_ok());
        l.exec(&lt, &mut f);

        assert_eq!(
            l.tail.load(Ordering::Relaxed),
            l.ctail.load(Ordering::Relaxed)
        );
        assert_eq!(
            l.tail.load(Ordering::Relaxed),
            l.ltails[0].load(Ordering::Relaxed)
        );
    }

    // Test that exec() doesn't do anything when the log is empty.
    #[test]
    fn test_log_exec_empty() {
        let l = Log::<Operation>::default();
        let lt = l.register().unwrap();

        let mut f = |_o: Operation, _mine| {
            assert!(false);
        };

        l.exec(&lt, &mut f);
    }

    // Test that exec() doesn't do anything if we're already up-to-date.
    #[test]
    fn test_log_exec_zero() {
        let l = Log::<Operation>::default();
        let lt = l.register().unwrap();

        let o = [Operation::Read];
        let mut f = |op: Operation, mine: bool| {
            assert_eq!(op, Operation::Read);
            assert!(mine);
        };
        let mut g = |_op: Operation, _mine: bool| {
            assert!(false);
        };

        assert!(l.append(&o, &lt, |_o: Operation, _mine| {}).is_ok());
        l.exec(&lt, &mut f);
        l.exec(&lt, &mut g);
    }

    // Test that multiple entries on the log can be executed correctly.
    #[test]
    fn test_log_exec_multiple() {
        let l = Log::<Operation>::default();
        let lt = l.register().unwrap();

        let o = [Operation::Read, Operation::Write(119)];
        let mut s = 0;
        let mut f = |op: Operation, _mine| match op {
            Operation::Read => s += 121,
            Operation::Write(v) => s += v,
            Operation::Invalid => assert!(false),
        };

        assert!(l.append(&o, &lt, |_o: Operation, _mine: bool| {}).is_ok());
        l.exec(&lt, &mut f);
        assert_eq!(s, 240);

        assert_eq!(
            l.tail.load(Ordering::Relaxed),
            l.ctail.load(Ordering::Relaxed)
        );
        assert_eq!(
            l.tail.load(Ordering::Relaxed),
            l.ltails[0].load(Ordering::Relaxed)
        );
    }

    // Test that the replica local mask is updated correctly when executing over
    // a wrapped around log.
    #[test]
    fn test_log_exec_wrap() {
        let l = Log::<Operation>::default();
        let lt = l.register().unwrap();

        let o: [Operation; 1024] = unsafe {
            let mut a: [Operation; 1024] = ::std::mem::MaybeUninit::zeroed().assume_init();
            for i in &mut a[..] {
                ::std::ptr::write(i, Operation::Read);
            }
            a
        };
        let mut f = |op: Operation, mine: bool| {
            assert_eq!(op, Operation::Read);
            assert!(mine);
        };

        assert!(l.append(&o, &lt, |_o: Operation, _mine| {}).is_ok()); // Required for GC to work correctly.
        l.next.store(2, Ordering::SeqCst);
        l.head.store(2 * 8192, Ordering::SeqCst);
        l.tail.store(l.slog.len() - 10, Ordering::SeqCst);
        assert!(l.append(&o, &lt, |_o: Operation, _mine| {}).is_ok());

        l.ltails[0].store(l.slog.len() - 10, Ordering::SeqCst);
        l.exec(&lt, &mut f);

        assert_eq!(l.lmasks[0].get(), false);
        assert_eq!(l.tail.load(Ordering::Relaxed), l.slog.len() + 1014);
    }

    // Tests that exec() panics if the head of the log advances beyond the tail.
    #[test]
    #[should_panic]
    fn test_exec_panic() {
        let l = Log::<Operation>::default();
        let lt = l.register().unwrap();

        let o: [Operation; 1024] = unsafe {
            let mut a: [Operation; 1024] = ::std::mem::MaybeUninit::zeroed().assume_init();
            for i in &mut a[..] {
                ::std::ptr::write(i, Operation::Read);
            }
            a
        };
        let mut f = |_op: Operation, _mine| {
            assert!(false);
        };

        assert!(l.append(&o, &lt, |_o: Operation, _mine| {}).is_ok());
        l.head.store(8192, Ordering::SeqCst);

        l.exec(&lt, &mut f);
    }

    // Tests that operations are cloned when added to the log, and that
    // they are correctly dropped once overwritten.
    #[test]
    fn test_log_change_refcount() {
        let l = Log::<Arc<Operation>>::default();
        let lt = l.register().unwrap();

        let o1 = [Arc::new(Operation::Read)];
        let o2 = [Arc::new(Operation::Read)];
        assert_eq!(Arc::strong_count(&o1[0]), 1);
        assert_eq!(Arc::strong_count(&o2[0]), 1);

        assert!(l
            .append(&o1[..], &lt, |_o: Arc<Operation>, _mine| {})
            .is_ok());
        assert_eq!(Arc::strong_count(&o1[0]), 2);
        assert!(l
            .append(&o1[..], &lt, |_o: Arc<Operation>, _mine| {})
            .is_ok());
        assert_eq!(Arc::strong_count(&o1[0]), 3);

        unsafe { l.reset() };

        // Over here, we overwrite entries that were written to by the two
        // previous appends. This decreases the refcount of o1 and increases
        // the refcount of o2.
        assert!(l
            .append(&o2[..], &lt, |_o: Arc<Operation>, _mine| {})
            .is_ok());
        assert_eq!(Arc::strong_count(&o1[0]), 2);
        assert_eq!(Arc::strong_count(&o2[0]), 2);
        assert!(l
            .append(&o2[..], &lt, |_o: Arc<Operation>, _mine| {})
            .is_ok());
        assert_eq!(Arc::strong_count(&o1[0]), 1);
        assert_eq!(Arc::strong_count(&o2[0]), 3);
    }

    // Tests that operations are cloned when added to the log, and that
    // they are correctly dropped once overwritten after the GC.
    #[test]
    fn test_log_refcount_change_with_gc() {
        let entry_size = 64;
        let total_entries = 16384;

        assert_eq!(Log::<Arc<Operation>>::entry_size(), entry_size);
        let size: usize = total_entries * entry_size;
        let l = Log::<Arc<Operation>>::new_with_bytes(size, Default::default());
        let lt = l.register().unwrap();
        let o1 = [Arc::new(Operation::Read)];
        let o2 = [Arc::new(Operation::Read)];
        assert_eq!(Arc::strong_count(&o1[0]), 1);
        assert_eq!(Arc::strong_count(&o2[0]), 1);

        for i in 1..(total_entries + 1) {
            assert!(l
                .append(&o1[..], &lt, |_o: Arc<Operation>, _mine| {})
                .is_ok());
            assert_eq!(Arc::strong_count(&o1[0]), i + 1);
        }
        assert_eq!(Arc::strong_count(&o1[0]), total_entries + 1);

        for i in 1..(total_entries + 1) {
            assert!(l
                .append(&o2[..], &lt, |_o: Arc<Operation>, _mine| {})
                .is_ok());
            assert_eq!(Arc::strong_count(&o1[0]), (total_entries + 1) - i);
            assert_eq!(Arc::strong_count(&o2[0]), i + 1);
        }
        assert_eq!(Arc::strong_count(&o1[0]), 1);
        assert_eq!(Arc::strong_count(&o2[0]), total_entries + 1);
    }

    // Tests that is_replica_synced_for_read() works correctly; it returns
    // false when a replica is not synced up and true when it is.
    #[test]
    fn test_replica_synced_for_read() {
        let l = Log::<Operation>::default();
        let one = l.register().unwrap();
        let two = l.register().unwrap();

        assert_eq!(one, LogToken(1));
        assert_eq!(two, LogToken(2));

        let o = [Operation::Read];
        let mut f = |op: Operation, mine: bool| {
            assert_eq!(op, Operation::Read);
            assert!(mine);
        };

        assert!(l.append(&o, &one, |_o: Operation, _mine| {}).is_ok());
        l.exec(&one, &mut f);
        assert_eq!(l.is_replica_synced_for_reads(&one, l.get_ctail()), true);
        assert_eq!(l.is_replica_synced_for_reads(&two, l.get_ctail()), false);

        let mut f = |op: Operation, mine: bool| {
            assert_eq!(op, Operation::Read);
            assert!(!mine);
        };
        l.exec(&two, &mut f);
        assert_eq!(l.is_replica_synced_for_reads(&two, l.get_ctail()), true);
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    struct Blob(usize);

    fn blob_len(b: &Blob) -> usize {
        b.0
    }

    struct Region {
        ptr: *mut u8,
        layout: std::alloc::Layout,
    }

    impl Region {
        fn new(bytes: usize) -> Region {
            let layout =
                std::alloc::Layout::from_size_align(bytes, 4096).unwrap();
            let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
            assert!(!ptr.is_null());
            Region { ptr, layout }
        }
    }

    impl Drop for Region {
        fn drop(&mut self) {
            unsafe { std::alloc::dealloc(self.ptr, self.layout) };
        }
    }

    const ENTRIES: usize = 2 * GC_FROM_HEAD;

    #[test]
    fn test_register_at_fixed_membership() {
        let bytes = Log::<Blob>::shm_bytes(ENTRIES, 1024);
        let r = Region::new(bytes);
        let l = unsafe { Log::<Blob>::init_shared(r.ptr, ENTRIES, 3, 1024) };
        assert!(l.register_at(0).is_none());
        assert_eq!(l.register_at(1), Some(LogToken(1)));
        assert_eq!(l.register_at(3), Some(LogToken(3)));
        assert!(l.register_at(4).is_none());
        assert_eq!(l.find_min_tail(), (0, 0));
    }

    #[test]
    fn test_dtail_holds_back_gc() {
        let l = Log::<Blob>::new_with_bytes(1 << 20, Bulk::with_bytes(4096));
        let one = l.register().unwrap();
        let two = l.register().unwrap();
        let ops = [Blob(0), Blob(0), Blob(0)];
        assert!(l.append(&ops, &one, |_, _| {}).is_ok());
        l.exec(&one, &mut |_, _| {});
        l.exec(&two, &mut |_, _| {});
        assert_eq!(l.find_min_tail().1, 3);
        l.set_dtail(&two, 1);
        assert_eq!(l.find_min_tail(), (1, 1));
        l.set_dtail(&two, usize::MAX);
        assert_eq!(l.find_min_tail().1, 3);
    }

    #[test]
    fn test_bulk_lines_in_log_order() {
        let l =
            Log::<Blob>::new_with_bytes(1 << 20, Bulk::with_bytes(10 * LINE));
        let one = l.register().unwrap();
        let ops = [Blob(100), Blob(0), Blob(1), Blob(64)];
        let mut seen = std::vec::Vec::new();
        let f = |o: Blob, mine: bool, at: LogPos| {
            assert!(mine);
            seen.push((o, at));
        };
        assert!(l.append_with(&ops, &one, blob_len, f).is_ok());
        l.exec_at(&one, &mut |o, _, at| seen.push((o, at)));
        let pos: std::vec::Vec<_> = seen
            .iter()
            .map(|(_, at)| (at.idx, at.bulk_pos, at.bulk_len))
            .collect();
        assert_eq!(pos, [(0, 0, 100), (1, 2, 0), (2, 2, 1), (3, 3, 64)]);
        assert!(!l.is_complete(0));
        assert!(l.is_complete(1));
        assert!(!l.is_complete(2));
        l.complete(0);
        assert!(l.is_complete(0));
        assert_eq!(l.bulk_ptr(2) as usize - l.bulk_ptr(0) as usize, 2 * LINE);
    }

    #[test]
    fn test_bulk_wraps_to_line_zero() {
        let l =
            Log::<Blob>::new_with_bytes(1 << 20, Bulk::with_bytes(4 * LINE));
        let one = l.register().unwrap();
        let mut at = std::vec::Vec::new();
        for op in [Blob(3 * LINE), Blob(2 * LINE)] {
            assert!(l.append_with(&[op], &one, blob_len, |_, _, _| {}).is_ok());
            l.exec_at(&one, &mut |_, _, p| at.push(p.bulk_pos));
        }
        assert_eq!(at, [0, 4]);
        assert_eq!(l.bulk_ptr(4), l.bulk_ptr(0));
    }

    #[test]
    fn test_bulk_full_waits_for_slow_replica() {
        let l =
            Log::<Blob>::new_with_bytes(1 << 20, Bulk::with_bytes(4 * LINE));
        let one = l.register().unwrap();
        let two = l.register().unwrap();
        let big = [Blob(3 * LINE)];
        assert!(l.append_with(&big, &one, blob_len, |_, _, _| {}).is_ok());
        l.exec_at(&one, &mut |_, _, _| {});
        assert_eq!(l.append_with(&big, &one, blob_len, |_, _, _| {}), Err(1));
        l.exec_at(&two, &mut |_, _, _| {});
        l.set_dtail(&two, 0);
        assert_eq!(l.append_with(&big, &one, blob_len, |_, _, _| {}), Err(1));
        l.set_dtail(&two, usize::MAX);
        assert!(l.append_with(&big, &one, blob_len, |_, _, _| {}).is_ok());
    }

    #[test]
    fn test_bulk_empty_ring_never_blocks_after_skip() {
        let l =
            Log::<Blob>::new_with_bytes(1 << 20, Bulk::with_bytes(4 * LINE));
        let one = l.register().unwrap();
        let mut at = std::vec::Vec::new();
        for op in [Blob(2 * LINE), Blob(3 * LINE), Blob(4 * LINE)] {
            assert!(l.append_with(&[op], &one, blob_len, |_, _, _| {}).is_ok());
            l.exec_at(&one, &mut |_, _, p| at.push(p.bulk_pos));
        }
        assert_eq!(at, [0, 4, 8]);
    }

    #[test]
    fn test_scan_reports_matching_entries() {
        let l = Log::<Blob>::new_with_bytes(1 << 20, Bulk::with_bytes(4096));
        let one = l.register().unwrap();
        let ops = [Blob(0), Blob(7), Blob(0)];
        assert!(l.append_with(&ops, &one, |_| 0, |_, _, _| {}).is_ok());
        assert!(l.scan(0, 3, |o, at| o.0 == 7 && at.idx == 1));
        assert!(!l.scan(2, 3, |o, _| o.0 == 7));
    }

    #[test]
    fn test_placed_log_is_relocatable() {
        let bytes = Log::<Blob>::shm_bytes(ENTRIES, 8 * LINE);
        let a = Region::new(bytes);
        let l =
            unsafe { Log::<Blob>::init_shared(a.ptr, ENTRIES, 2, 8 * LINE) };
        let one = l.register_at(1).unwrap();
        let ops = [Blob(5), Blob(70)];
        assert!(l.append_with(&ops, &one, blob_len, |_, _, _| {}).is_ok());
        unsafe { core::ptr::write_bytes(l.bulk_ptr(0), 0xab, 5) };
        l.complete(0);

        let b = Region::new(bytes);
        unsafe { core::ptr::copy_nonoverlapping(a.ptr, b.ptr, bytes) };
        let m = unsafe { Log::<Blob>::attach(b.ptr) };
        let two = m.register_at(2).unwrap();
        let mut seen = std::vec::Vec::new();
        m.exec_at(&two, &mut |o, mine, at| {
            assert!(!mine);
            let first = unsafe { *m.bulk_ptr(at.bulk_pos) };
            seen.push((o, at.bulk_pos, first, m.is_complete(at.idx)));
        });
        assert_eq!(seen, [(Blob(5), 0, 0xab, true), (Blob(70), 1, 0, false)]);
        assert!((m.bulk_ptr(0) as usize).wrapping_sub(b.ptr as usize) < bytes);
        assert_eq!(m.ltail(&two), 2);
    }
}
