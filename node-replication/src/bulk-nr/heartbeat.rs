// Copyright © 2019-2022 VMware, Inc. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0 OR MIT

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::Thread;
use std::time::Duration;

use nix::errno::Errno;
use nix::sys::time::TimeSpec;
use nix::time::{clock_nanosleep, ClockId, ClockNanosleepFlags};

use super::log::{monotonic_ns, LogInner};

pub const LAG_BEATS: usize = 3;

const NS: usize = 1_000_000_000;

fn sleep_until_ns(t: usize) {
    let ts = TimeSpec::new((t / NS) as _, (t % NS) as _);
    loop {
        match clock_nanosleep(
            ClockId::CLOCK_MONOTONIC,
            ClockNanosleepFlags::TIMER_ABSTIME,
            &ts,
        ) {
            Err(Errno::EINTR) => continue,
            r => {
                r.expect("clock_nanosleep");
                return;
            }
        }
    }
}

pub(crate) fn wait_sealed(
    inner: &LogInner,
    stop: &AtomicBool,
) -> Option<(usize, usize)> {
    loop {
        if let Some(s) = inner.schedule() {
            return Some(s);
        }
        if stop.load(Ordering::Acquire) {
            return None;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

pub(crate) struct StopOnDrop<'a>(pub(crate) &'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

pub(crate) fn run(
    inner: &LogInner,
    locals: &[usize],
    needs: &[AtomicBool],
    worker: &Thread,
    stop: &AtomicBool,
) {
    let (epoch, period) = match wait_sealed(inner, stop) {
        Some(s) => s,
        None => return,
    };
    let mut hist = VecDeque::with_capacity(LAG_BEATS + 1);
    let mut k = monotonic_ns().saturating_sub(epoch) / period;
    while !stop.load(Ordering::Acquire) {
        sleep_until_ns(epoch + k * period);
        for &me in locals {
            inner.set_beat(me, k);
        }
        for r in 0..inner.registered() {
            if locals.contains(&r) || inner.is_dead(r) {
                continue;
            }
            if k.saturating_sub(inner.beats(r)) >= 2 && inner.mark_dead(r) {
                warn!("bulk_nr: node {} missed two heartbeats", r);
            }
        }
        hist.push_back((inner.commit_tail(), inner.dcommit()));
        if hist.len() > LAG_BEATS {
            let (ct, dc) = hist.pop_front().unwrap();
            let mut wake = false;
            for (i, &me) in locals.iter().enumerate() {
                if inner.ltail(me) < ct || inner.dltail(me) < dc {
                    needs[i].store(true, Ordering::Release);
                    wake = true;
                }
            }
            if wake {
                worker.unpark();
            }
        }
        let slot = monotonic_ns().saturating_sub(epoch) / period;
        k = core::cmp::max(k + 1, slot);
    }
}

#[cfg(test)]
mod tests {
    use super::super::replica::test::Data;
    use super::super::{Log, NodeReplicated};
    use super::*;
    use core::num::NonZeroUsize;
    use std::thread;

    const P: Duration = Duration::from_millis(50);

    fn beat(inner: &LogInner, me: usize, stop: &AtomicBool) {
        let needs = [AtomicBool::new(false)];
        run(inner, &[me], &needs, &thread::current(), stop);
    }

    #[test]
    fn live_nodes_stay_alive_and_in_step() {
        let l = Log::<u64>::new_heap(0, 0);
        l.register().unwrap();
        l.register().unwrap();
        l.seal(P);
        let inner = l.inner();
        let stop = AtomicBool::new(false);
        thread::scope(|s| {
            s.spawn(|| beat(inner, 0, &stop));
            s.spawn(|| beat(inner, 1, &stop));
            let _g = StopOnDrop(&stop);
            thread::sleep(P * 10);
            assert!(!l.is_dead(0) && !l.is_dead(1));
            let (a, b) = (l.heartbeat_count(0), l.heartbeat_count(1));
            assert!(a >= 5 && a.abs_diff(b) <= 1);
            stop.store(true, Ordering::Release);
        });
    }

    #[test]
    fn silent_node_is_marked_dead() {
        let l = Log::<u64>::new_heap(0, 0);
        l.register().unwrap();
        l.register().unwrap();
        l.seal(P);
        let inner = l.inner();
        let (stop_a, stop_b) = (AtomicBool::new(false), AtomicBool::new(false));
        thread::scope(|s| {
            s.spawn(|| beat(inner, 0, &stop_a));
            s.spawn(|| beat(inner, 1, &stop_b));
            let _ga = StopOnDrop(&stop_a);
            let _gb = StopOnDrop(&stop_b);
            thread::sleep(P * 5);
            assert!(!l.is_dead(1));
            stop_b.store(true, Ordering::Release);
            thread::sleep(P * 6);
            assert!(l.is_dead(1));
            assert!(!l.is_dead(0));
            stop_a.store(true, Ordering::Release);
        });
    }

    #[test]
    fn node_that_never_beats_is_marked_dead() {
        let l = Log::<u64>::new_heap(0, 0);
        l.register().unwrap();
        l.register().unwrap();
        l.seal(P);
        let inner = l.inner();
        let stop = AtomicBool::new(false);
        thread::scope(|s| {
            s.spawn(|| beat(inner, 0, &stop));
            let _g = StopOnDrop(&stop);
            thread::sleep(P * 6);
            assert!(l.is_dead(1));
            stop.store(true, Ordering::Release);
        });
    }

    #[test]
    fn register_after_seal_is_refused() {
        let l = Log::<u64>::new_heap(0, 0);
        l.register().unwrap();
        l.seal(P);
        assert!(l.register().is_none());
    }

    #[test]
    fn idle_replica_is_caught_up() {
        let two = NonZeroUsize::new(2).unwrap();
        let log = Log::new_heap(0, 0);
        let nr = NodeReplicated::<Data>::new(two, |_| 0, log).unwrap();
        nr.log.seal(Duration::from_millis(5));
        let stop = AtomicBool::new(false);
        thread::scope(|s| {
            s.spawn(|| nr.run_heartbeat(&stop));
            let _g = StopOnDrop(&stop);
            let t = nr.register(0).unwrap();
            let len = nr.log.ops_len();
            for i in 0..3 * len as u64 {
                assert!(nr.execute_mut(i, t).is_ok());
            }
            assert!(nr.log.head() > len);
            assert!(!nr.log.is_dead(1));
            stop.store(true, Ordering::Release);
        });
    }
}
