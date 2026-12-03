#![cfg(all(feature = "scr", feature = "std", not(loom)))]

mod common;

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use common::bulkfs::{gen_data, Fs, Op, Read, Resp};
use node_replication::bulk_nr::{Log, NodeReplicated, LINE};
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};

type Nr = NodeReplicated<Fs>;

fn make(replicas: usize) -> Nr {
    let log = Log::<Op>::new_heap(0, 0);
    let nr = Nr::new(NonZeroUsize::new(replicas).unwrap(), |_| 0, log).unwrap();
    nr.log().seal(Duration::from_millis(10));
    nr
}

struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

fn with_heartbeat<T>(nr: &Nr, f: impl FnOnce() -> T) -> T {
    let stop = AtomicBool::new(false);
    thread::scope(|s| {
        s.spawn(|| nr.run_heartbeat(&stop));
        let _stop = StopOnDrop(&stop);
        f()
    })
}

fn data(nr: &Nr, rid: usize, ino: u32, off: u64, len: u64) -> Vec<u8> {
    let t = nr.register(rid).unwrap();
    match nr.execute(Read::Data { ino, off, len }, t) {
        Resp::Data(d) => d,
        r => panic!("unexpected {:?}", r),
    }
}

#[test]
fn stalled_copy_does_not_block_metadata_and_blocks_reads() {
    let nr = make(2);
    with_heartbeat(&nr, || {
        let t0 = nr.register(0).unwrap();
        let w = Op::Write {
            ino: 1,
            off: 0,
            seed: 11,
        };
        let src = gen_data(11, 4096);
        let (_, ls) = nr.execute_mut_bulk_begin(w, src.len(), t0);

        let t1 = nr.register(1).unwrap();
        let start = Instant::now();
        for _ in 0..200 {
            nr.execute_mut(Op::Touch { ino: 2 }, t1);
        }
        match nr.execute(Read::Stat { ino: 1 }, t1) {
            Resp::Stat(Some((4096, _))) => {}
            r => panic!("unexpected {:?}", r),
        }
        assert!(start.elapsed() < Duration::from_secs(5));
        assert_eq!(nr.log().dcommit(), 0);

        let done = AtomicBool::new(false);
        let finishing = AtomicBool::new(false);
        thread::scope(|s| {
            let h = s.spawn(|| {
                let d = data(&nr, 1, 1, 0, 4096);
                assert!(finishing.load(Ordering::Acquire));
                done.store(true, Ordering::Release);
                d
            });
            thread::sleep(Duration::from_millis(300));
            assert!(!done.load(Ordering::Acquire));
            finishing.store(true, Ordering::Release);
            nr.execute_mut_bulk_finish(ls, &src);
            assert_eq!(h.join().unwrap(), src);
        });
    });
}

#[test]
fn write_wrapping_the_data_ring_round_trips() {
    let nr = make(1);
    with_heartbeat(&nr, || {
        let t = nr.register(0).unwrap();
        let cap = nr.log().data_len();
        let size = 700 * 1024;
        let mut wrapped = false;
        let mut k = 0u64;
        while !wrapped {
            k += 1;
            let w = Op::Write {
                ino: k as u32,
                off: 0,
                seed: k,
            };
            let src = gen_data(k, size);
            let (_, ls) = nr.execute_mut_bulk_begin(w, size, t);
            let end = ls + (size + LINE - 1) / LINE;
            wrapped = (ls % cap) + (end - ls) > cap;
            nr.execute_mut_bulk_finish(ls, &src);
            assert_eq!(data(&nr, 0, k as u32, 0, size as u64), src);
            assert!(k < 10);
        }
    });
}

#[test]
fn overlapping_writes_finishing_in_reverse_give_log_order() {
    let nr = make(2);
    with_heartbeat(&nr, || {
        let t0 = nr.register(0).unwrap();
        let t1 = nr.register(1).unwrap();
        let a = gen_data(1, 1000);
        let b = gen_data(2, 1000);
        let (_, la) = nr.execute_mut_bulk_begin(
            Op::Write {
                ino: 1,
                off: 0,
                seed: 1,
            },
            1000,
            t0,
        );
        let (_, lb) = nr.execute_mut_bulk_begin(
            Op::Write {
                ino: 1,
                off: 500,
                seed: 2,
            },
            1000,
            t1,
        );
        assert!(lb > la);
        let bdone = AtomicBool::new(false);
        thread::scope(|s| {
            s.spawn(|| {
                nr.execute_mut_bulk_finish(lb, &b);
                bdone.store(true, Ordering::Release);
            });
            thread::sleep(Duration::from_millis(200));
            assert!(!bdone.load(Ordering::Acquire));
            nr.execute_mut_bulk_finish(la, &a);
        });
        let mut expect = a[..500].to_vec();
        expect.extend_from_slice(&b);
        assert_eq!(data(&nr, 0, 1, 0, 1500), expect);
        assert_eq!(data(&nr, 1, 1, 0, 1500), expect);
    });
}

#[test]
fn read_racing_replayed_write_never_sees_new_size_with_old_bytes() {
    let nr = make(2);
    let block = 512usize;
    let n = 2000u64;
    let stop = AtomicBool::new(false);
    let checks = AtomicUsize::new(0);
    let longest = AtomicUsize::new(0);
    with_heartbeat(&nr, || {
        thread::scope(|s| {
            s.spawn(|| {
                let t = nr.register(0).unwrap();
                for k in 0..n {
                    let w = Op::Write {
                        ino: 1,
                        off: k * block as u64,
                        seed: k,
                    };
                    nr.execute_mut_bulk(w, &gen_data(k, block), t);
                }
                stop.store(true, Ordering::Release);
            });
            s.spawn(|| {
                let t = nr.register(1).unwrap();
                while !stop.load(Ordering::Acquire) {
                    let r = nr.execute(
                        Read::Data {
                            ino: 1,
                            off: 0,
                            len: u64::MAX / 2,
                        },
                        t,
                    );
                    let d = match r {
                        Resp::Data(d) => d,
                        r => panic!("unexpected {:?}", r),
                    };
                    assert_eq!(d.len() % block, 0);
                    for (k, c) in d.chunks(block).enumerate() {
                        assert_eq!(c, &gen_data(k as u64, block)[..]);
                    }
                    checks.fetch_add(1, Ordering::Relaxed);
                    longest.fetch_max(d.len(), Ordering::Relaxed);
                }
            });
        });
    });
    assert!(checks.load(Ordering::Relaxed) > 0);
    assert!(longest.load(Ordering::Relaxed) > 0);
    assert_eq!(data(&nr, 1, 1, 0, u64::MAX / 2).len(), block * n as usize);
}

#[test]
fn write_truncate_extend_with_pending_fill_matches_model() {
    for seed in 0..20u64 {
        let nr = make(1);
        with_heartbeat(&nr, || {
            let t = nr.register(0).unwrap();
            let mut model = Fs::default();
            let mut rng = SmallRng::seed_from_u64(seed);
            let mut pending: std::collections::VecDeque<(usize, Vec<u8>)> =
                Default::default();
            for step in 0..300u64 {
                let ino = rng.gen_range(0..3u32);
                match rng.gen_range(0..10) {
                    0..=4 => {
                        let off = rng.gen_range(0..8192u64);
                        let len = rng.gen_range(0..3000usize);
                        let s = seed * 1_000_000 + step;
                        let op = Op::Write { ino, off, seed: s };
                        let (r, ls) = nr.execute_mut_bulk_begin(op, len, t);
                        assert_eq!(r, model.apply_direct(op, len));
                        pending.push_back((ls, gen_data(s, len)));
                    }
                    5..=6 => {
                        let size = rng.gen_range(0..10000u64);
                        let op = Op::Truncate { ino, size };
                        assert_eq!(
                            nr.execute_mut(op, t),
                            model.apply_direct(op, 0)
                        );
                    }
                    7 => {
                        let op = Op::Unlink { ino };
                        assert_eq!(
                            nr.execute_mut(op, t),
                            model.apply_direct(op, 0)
                        );
                    }
                    _ => {
                        let op = Op::Touch { ino };
                        assert_eq!(
                            nr.execute_mut(op, t),
                            model.apply_direct(op, 0)
                        );
                    }
                }
                if rng.gen_range(0..4) == 0 {
                    while let Some((ls, src)) = pending.pop_front() {
                        nr.execute_mut_bulk_finish(ls, &src);
                        if rng.gen_bool(0.5) {
                            break;
                        }
                    }
                }
                if pending.is_empty() {
                    let ino = rng.gen_range(0..3u32);
                    let r = Read::Data {
                        ino,
                        off: 0,
                        len: 1 << 20,
                    };
                    assert_eq!(nr.execute(r, t), model.read(r));
                }
            }
            while let Some((ls, src)) = pending.pop_front() {
                nr.execute_mut_bulk_finish(ls, &src);
            }
            for ino in 0..3 {
                let r = Read::Data {
                    ino,
                    off: 0,
                    len: 1 << 20,
                };
                assert_eq!(nr.execute(r, t), model.read(r));
            }
            assert_eq!(nr.execute(Read::Hash, t), Resp::Hash(model.hash()));
        });
    }
}

#[test]
fn owner_of_pending_copy_is_not_starved_by_full_data_ring() {
    use node_replication::bulk_nr::DBATCH_MAX;
    let nr = make(1);
    with_heartbeat(&nr, || {
        let big = DBATCH_MAX * LINE;
        let ta = nr.register(0).unwrap();
        let tb = nr.register(0).unwrap();
        let tc = nr.register(0).unwrap();
        let (_, la) = nr.execute_mut_bulk_begin(
            Op::Write {
                ino: 1,
                off: 0,
                seed: 1,
            },
            big,
            ta,
        );
        let (_, lb) = nr.execute_mut_bulk_begin(
            Op::Write {
                ino: 2,
                off: 0,
                seed: 2,
            },
            big,
            tb,
        );
        let nr = &nr;
        let (tx, rx) = std::sync::mpsc::channel();
        thread::scope(|s| {
            s.spawn(move || {
                let w = Op::Write {
                    ino: 3,
                    off: 0,
                    seed: 3,
                };
                nr.execute_mut_bulk(w, &gen_data(3, big), tc);
            });
            thread::sleep(Duration::from_millis(100));
            s.spawn(move || {
                nr.execute_mut(Op::Touch { ino: 9 }, ta);
                tx.send(()).unwrap();
            });
            let ok = rx.recv_timeout(Duration::from_secs(10)).is_ok();
            nr.execute_mut_bulk_finish(la, &gen_data(1, big));
            nr.execute_mut_bulk_finish(lb, &gen_data(2, big));
            assert!(ok, "metadata op stalled behind a full data ring");
        });
        for ino in 1..4u32 {
            assert_eq!(
                data(nr, 0, ino, 0, big as u64),
                gen_data(ino as u64, big)
            );
        }
    });
}
