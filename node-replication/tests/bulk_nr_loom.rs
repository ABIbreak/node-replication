#![cfg(all(loom, feature = "scr", feature = "std"))]

use loom::cell::UnsafeCell;
use loom::sync::atomic::{AtomicUsize, Ordering};
use loom::sync::Arc;
use loom::thread;

use node_replication::bulk_nr::{Log, LogInner, LogOp};

fn model(bound: usize, f: impl Fn() + Sync + Send + 'static) {
    let mut b = loom::model::Builder::new();
    if b.preemption_bound.is_none() {
        b.preemption_bound = Some(bound);
    }
    b.max_branches = 10_000;
    b.check(f);
}

#[test]
fn mcs_three_appenders_mutual_exclusion() {
    model(2, || {
        let inner = Arc::new(LogInner::new());
        let cs = Arc::new(UnsafeCell::new(0usize));
        let run = |me: usize, inner: &LogInner, cs: &UnsafeCell<usize>| {
            inner.mcs_acquire(me);
            cs.with_mut(|c| unsafe { *c += 1 });
            inner.mcs_release(me);
        };
        let hs: Vec<_> = (1..3)
            .map(|me| {
                let (inner, cs) = (inner.clone(), cs.clone());
                thread::spawn(move || run(me, &inner, &cs))
            })
            .collect();
        run(0, &inner, &cs);
        for h in hs {
            h.join().unwrap();
        }
        assert_eq!(cs.with(|c| unsafe { *c }), 3);
    });
}

#[test]
fn dcommit_advances_in_order_and_publishes_data() {
    model(1, || {
        let inner = Arc::new(LogInner::new());
        let cells: Arc<Vec<UnsafeCell<usize>>> =
            Arc::new((0..3).map(|_| UnsafeCell::new(0)).collect());
        let ranges = [(0usize, 2usize), (2, 1), (3, 4)];
        let hs: Vec<_> = (1..3)
            .map(|i| {
                let (inner, cells) = (inner.clone(), cells.clone());
                let (s, l) = ranges[i];
                thread::spawn(move || {
                    cells[i].with_mut(|c| unsafe { *c = i + 1 });
                    inner.dcommit_advance(s, l);
                    assert!(inner.dcommit() >= s + l);
                    if i == 2 {
                        for j in 0..3 {
                            assert_eq!(cells[j].with(|c| unsafe { *c }), j + 1);
                        }
                    }
                })
            })
            .collect();
        cells[0].with_mut(|c| unsafe { *c = 1 });
        inner.dcommit_advance(ranges[0].0, ranges[0].1);
        for h in hs {
            h.join().unwrap();
        }
        assert_eq!(inner.dcommit(), 7);
    });
}

#[test]
fn reservation_races_gc_wait() {
    model(2, || {
        let log = Arc::new(Log::<u64>::new_heap(0, 0));
        let a = log.register().unwrap();
        let b = log.register().unwrap();
        assert_eq!(log.ops_len(), 4);
        let done = Arc::new(AtomicUsize::new(0));
        let hs: Vec<_> = vec![a, b]
            .into_iter()
            .enumerate()
            .map(|(who, t)| {
                let (log, done) = (log.clone(), done.clone());
                thread::spawn(move || {
                    let mut seen = Vec::new();
                    for k in 0..3u64 {
                        let ops = [LogOp {
                            op: who as u64 * 10 + k,
                            bytes: 0,
                        }];
                        let mut s = [0; 1];
                        loop {
                            let mut f =
                                |o: LogOp<u64>, _m: bool| seen.push(o.op);
                            if log.append(&ops, &mut s, &t, &mut f).is_ok() {
                                break;
                            }
                            thread::yield_now();
                        }
                        log.exec(&t, &mut |o: LogOp<u64>, _m| seen.push(o.op));
                    }
                    done.fetch_add(1, Ordering::AcqRel);
                    while done.load(Ordering::Acquire) < 2 {
                        log.exec(&t, &mut |o: LogOp<u64>, _m| seen.push(o.op));
                        thread::yield_now();
                    }
                    log.exec(&t, &mut |o: LogOp<u64>, _m| seen.push(o.op));
                    seen
                })
            })
            .collect();
        let s: Vec<Vec<u64>> =
            hs.into_iter().map(|h| h.join().unwrap()).collect();
        assert_eq!(s[0], s[1]);
        assert_eq!(s[0].len(), 6);
        assert_eq!(log.tail(), 6);
        assert!(log.head() >= 2);
    });
}
