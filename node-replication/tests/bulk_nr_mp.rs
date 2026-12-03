#![cfg(all(feature = "scr", feature = "std", not(loom)))]

mod common;

use std::env;
use std::fs::{self, OpenOptions};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant};

use common::bulkfs::{gen_data, Fs, Op, Read, Resp};
use node_replication::bulk_nr::{Log, LogInner, NodeReplicated};
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};

type Nr = NodeReplicated<Fs>;
type L = Log<Op>;

static SERIAL: Mutex<()> = Mutex::new(());

const HB_PERIOD: Duration = Duration::from_millis(100);

#[repr(C)]
struct Ctl {
    done: AtomicUsize,
    began: AtomicUsize,
    finishing: AtomicUsize,
    quiescent: AtomicUsize,
    left: AtomicUsize,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Case {
    Agreement,
    NoHol,
    ReaderFailure,
    IdleHeartbeat,
    NoHeartbeat,
}

impl Case {
    fn name(self) -> &'static str {
        match self {
            Case::Agreement => "mp_agreement",
            Case::NoHol => "mp_no_head_of_line_blocking",
            Case::ReaderFailure => "mp_reader_failure",
            Case::IdleHeartbeat => "mp_idle_node_with_heartbeat",
            Case::NoHeartbeat => "mp_node_without_heartbeat_is_marked_dead",
        }
    }

    fn rings(self) -> (usize, usize) {
        match self {
            Case::Agreement => (1 << 14, L::min_data()),
            _ => (L::min_ops(), L::min_data()),
        }
    }
}

fn page_round(n: usize) -> usize {
    (n + 4095) & !4095
}

struct Shm {
    inner: *mut LogInner,
    ops: *mut u8,
    data: *mut u8,
    ctl: &'static Ctl,
    ops_len: usize,
    data_len: usize,
}

unsafe fn map(path: &Path, len: usize, create: bool) -> *mut u8 {
    let f = OpenOptions::new()
        .read(true)
        .write(true)
        .create(create)
        .truncate(create)
        .open(path)
        .unwrap();
    if create {
        f.set_len(len as u64).unwrap();
    }
    let p = libc::mmap(
        std::ptr::null_mut(),
        len,
        libc::PROT_READ | libc::PROT_WRITE,
        libc::MAP_SHARED,
        f.as_raw_fd(),
        0,
    );
    assert_ne!(p, libc::MAP_FAILED, "mmap {:?}", path);
    p as *mut u8
}

fn paths(prefix: &str) -> [PathBuf; 4] {
    ["inner", "ops", "data", "ctl"]
        .map(|s| PathBuf::from(format!("{prefix}_{s}")))
}

unsafe fn map_all(
    prefix: &str,
    ops_len: usize,
    data_len: usize,
    create: bool,
) -> Shm {
    let [pi, po, pd, pc] = paths(prefix);
    let inner = map(&pi, page_round(L::inner_bytes()), create);
    let ops = map(&po, page_round(L::ops_bytes(ops_len)), create);
    let data = map(&pd, page_round(L::data_bytes(data_len)), create);
    let ctl = map(&pc, 4096, create) as *const Ctl;
    Shm {
        inner: inner as *mut LogInner,
        ops,
        data,
        ctl: &*ctl,
        ops_len,
        data_len,
    }
}

impl Shm {
    fn log(&self) -> L {
        unsafe {
            L::from_raw(
                self.inner,
                self.ops,
                self.ops_len,
                self.data,
                self.data_len,
            )
        }
    }
}

fn shm_dir() -> PathBuf {
    let d = PathBuf::from("/dev/shm");
    if d.is_dir() {
        d
    } else {
        env::temp_dir()
    }
}

fn wait_until(what: &str, deadline: Duration, mut f: impl FnMut() -> bool) {
    let start = Instant::now();
    while !f() {
        assert!(start.elapsed() < deadline, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(1));
    }
}

fn env_usize(k: &str) -> usize {
    env::var(k).unwrap().parse().unwrap()
}

fn mixed(nr: &Nr, rid: usize, seed: u64, ops: usize, max_len: usize) {
    let t = nr.register(rid).unwrap();
    let mut rng = SmallRng::seed_from_u64(seed);
    for k in 0..ops as u64 {
        let ino = rng.gen_range(0..8u32);
        match rng.gen_range(0..20) {
            0..=9 => {
                let off = rng.gen_range(0..16384u64);
                let len = rng.gen_range(0..max_len);
                let s = (seed << 24) | k;
                nr.execute_mut_bulk(
                    Op::Write { ino, off, seed: s },
                    &gen_data(s, len),
                    t,
                );
            }
            10..=13 => {
                let size = rng.gen_range(0..20000u64);
                nr.execute_mut(Op::Truncate { ino, size }, t);
            }
            14 => {
                nr.execute_mut(Op::Unlink { ino }, t);
            }
            15..=16 => {
                let off = rng.gen_range(0..16384u64);
                nr.execute(
                    Read::Data {
                        ino,
                        off,
                        len: 4096,
                    },
                    t,
                );
            }
            _ => {
                nr.execute_mut(Op::Touch { ino }, t);
            }
        }
    }
}

fn final_hash(nr: &Nr) -> u64 {
    let log = nr.log();
    wait_until("quiescent log", Duration::from_secs(60), || {
        log.commit_tail() == log.tail() && log.dcommit() == log.dtail()
    });
    let t = nr.register(0).unwrap();
    nr.sync(t);
    match nr.execute(Read::Hash, t) {
        Resp::Hash(h) => h,
        r => panic!("unexpected {:?}", r),
    }
}

fn child(case: Case) {
    let node = env_usize("BULK_NR_NODE");
    let n = env_usize("BULK_NR_N");
    let prefix = env::var("BULK_NR_PREFIX").unwrap();
    let (ops_len, data_len) = case.rings();
    let shm = unsafe { map_all(&prefix, ops_len, data_len, false) };
    wait_until("init", Duration::from_secs(10), || unsafe {
        (*shm.inner).is_ready()
    });
    let log = shm.log();
    wait_until("my turn", Duration::from_secs(10), || {
        log.registered() == node
    });
    let nr = Nr::attach(log, |_| 0).unwrap();
    assert_eq!(nr.node_id(0), node);
    let log = nr.log();
    wait_until("all registered", Duration::from_secs(10), || {
        log.registered() == n
    });
    let ctl = shm.ctl;
    let idle = node == n - 1;
    let beats = !(case == Case::NoHeartbeat && idle);
    let stop = AtomicBool::new(false);

    thread::scope(|s| {
        if beats {
            s.spawn(|| nr.run_heartbeat(&stop));
        }
        let seed = 1000 + node as u64;
        let mut survivors = n;
        let mut result = String::from("ok");
        match case {
            Case::Agreement => {
                thread::scope(|w| {
                    for th in 0..2 {
                        let nr = &nr;
                        w.spawn(move || {
                            mixed(nr, 0, seed * 4 + th, 1500, 4096)
                        });
                    }
                });
            }
            Case::NoHol => {
                if node == 0 {
                    let t = nr.register(0).unwrap();
                    let src = gen_data(77, 65536);
                    let w = Op::Write {
                        ino: 100,
                        off: 0,
                        seed: 77,
                    };
                    let (_, ls) = nr.execute_mut_bulk_begin(w, src.len(), t);
                    ctl.began.store(1, Ordering::Release);
                    thread::sleep(Duration::from_millis(1500));
                    ctl.finishing.store(1, Ordering::Release);
                    nr.execute_mut_bulk_finish(ls, &src);
                } else {
                    wait_until("began", Duration::from_secs(30), || {
                        ctl.began.load(Ordering::Acquire) == 1
                    });
                    let t = nr.register(0).unwrap();
                    let start = Instant::now();
                    for k in 0..300u32 {
                        nr.execute_mut(Op::Touch { ino: k % 7 }, t);
                        nr.execute_mut(
                            Op::Truncate {
                                ino: 7,
                                size: k as u64,
                            },
                            t,
                        );
                    }
                    let meta = start.elapsed();
                    assert_eq!(ctl.finishing.load(Ordering::Acquire), 0);
                    assert!(
                        meta < Duration::from_secs(1),
                        "metadata took {meta:?}"
                    );
                    let r = nr.execute(
                        Read::Data {
                            ino: 100,
                            off: 0,
                            len: 65536,
                        },
                        t,
                    );
                    assert_eq!(ctl.finishing.load(Ordering::Acquire), 1);
                    assert_eq!(r, Resp::Data(gen_data(77, 65536)));
                    result =
                        format!("ok meta={meta:?} read={:?}", start.elapsed());
                }
            }
            Case::ReaderFailure => {
                survivors = n - 1;
                if node == n - 1 {
                    mixed(&nr, 0, seed, 200, 8192);
                    ctl.quiescent.store(1, Ordering::Release);
                    loop {
                        thread::sleep(Duration::from_secs(1));
                    }
                }
                mixed(&nr, 0, seed, 6000, 8192);
            }
            Case::IdleHeartbeat | Case::NoHeartbeat => {
                survivors = n - 1;
                if idle {
                    loop {
                        thread::sleep(Duration::from_secs(1));
                    }
                }
                mixed(&nr, 0, seed, 6000, 8192);
            }
        }

        ctl.done.fetch_add(1, Ordering::AcqRel);
        wait_until("done barrier", Duration::from_secs(120), || {
            ctl.done.load(Ordering::Acquire) >= survivors
        });
        if case == Case::Agreement || case == Case::ReaderFailure {
            result = format!("{}", final_hash(&nr));
        }
        if case == Case::ReaderFailure || case == Case::NoHeartbeat {
            let v = n - 1;
            assert!(log.is_dead(v));
            assert!(log.head() > log.ltail(v));
            assert!(log.refresh_dhead() > log.dltail(v));
            assert!(log.head() > 2 * log.ops_len());
            assert!(log.dhead() > 2 * log.data_len());
        }
        if case == Case::IdleHeartbeat {
            assert!(log.head() > 2 * log.ops_len());
            assert!(log.dhead() > 2 * log.data_len());
        }
        fs::write(format!("{prefix}_result_{node}"), result).unwrap();
        ctl.left.fetch_add(1, Ordering::AcqRel);
        wait_until("exit barrier", Duration::from_secs(120), || {
            ctl.left.load(Ordering::Acquire) >= survivors
        });
        stop.store(true, Ordering::Release);
    });
}

struct Outcome {
    statuses: Vec<Option<ExitStatus>>,
    timed_out: bool,
    marked_dead: Vec<usize>,
    killed: Vec<usize>,
    results: Vec<Option<String>>,
    shm: Shm,
    prefix: String,
}

impl Drop for Outcome {
    fn drop(&mut self) {
        for p in paths(&self.prefix) {
            let _ = fs::remove_file(p);
        }
        for i in 0..self.results.len() {
            let _ = fs::remove_file(format!("{}_result_{i}", self.prefix));
        }
    }
}

fn parent(
    case: Case,
    n: usize,
    sleepers: &[usize],
    deadline: Duration,
) -> Outcome {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let prefix = shm_dir()
        .join(format!("bulk_nr_{}_{}", case.name(), std::process::id()))
        .to_string_lossy()
        .into_owned();
    let (ops_len, data_len) = case.rings();
    let shm = unsafe { map_all(&prefix, ops_len, data_len, true) };
    unsafe { L::init_raw(shm.inner, shm.ops, ops_len, shm.data, data_len) };
    let log = shm.log();

    let exe = env::current_exe().unwrap();
    let mut children: Vec<Child> = (0..n)
        .map(|i| {
            Command::new(&exe)
                .args([
                    case.name(),
                    "--exact",
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env("BULK_NR_ROLE", "node")
                .env("BULK_NR_NODE", i.to_string())
                .env("BULK_NR_N", n.to_string())
                .env("BULK_NR_PREFIX", &prefix)
                .spawn()
                .unwrap()
        })
        .collect();

    let mut statuses: Vec<Option<ExitStatus>> = vec![None; n];
    let mut sealed = false;
    let mut killed = Vec::new();
    let start = Instant::now();
    let mut timed_out = false;
    loop {
        for (i, c) in children.iter_mut().enumerate() {
            if statuses[i].is_none() {
                statuses[i] = c.try_wait().unwrap();
            }
        }
        if statuses.iter().all(|s| s.is_some()) {
            break;
        }
        let workers_done = (0..n)
            .filter(|i| !sleepers.contains(i))
            .all(|i| statuses[i].is_some());
        if workers_done {
            for &i in sleepers {
                if statuses[i].is_none() {
                    let _ = children[i].kill();
                    statuses[i] = Some(children[i].wait().unwrap());
                }
            }
            break;
        }
        if case == Case::ReaderFailure
            && killed.is_empty()
            && shm.ctl.quiescent.load(Ordering::Acquire) == 1
        {
            children[n - 1].kill().unwrap();
            killed.push(n - 1);
        }
        if !sealed && log.registered() == n {
            log.seal(HB_PERIOD);
            sealed = true;
        }
        if start.elapsed() > deadline {
            timed_out = true;
            for (i, c) in children.iter_mut().enumerate() {
                if statuses[i].is_none() {
                    let _ = c.kill();
                    statuses[i] = Some(c.wait().unwrap());
                }
            }
            break;
        }
        thread::sleep(Duration::from_millis(5));
    }
    let results = (0..n)
        .map(|i| fs::read_to_string(format!("{prefix}_result_{i}")).ok())
        .collect();
    let marked_dead = (0..n).filter(|&r| log.is_dead(r)).collect();
    Outcome {
        statuses,
        timed_out,
        marked_dead,
        killed,
        results,
        shm,
        prefix,
    }
}

fn is_child() -> bool {
    env::var("BULK_NR_ROLE").as_deref() == Ok("node")
}

fn all_ok(o: &Outcome, except: &[usize]) {
    for (i, s) in o.statuses.iter().enumerate() {
        if !except.contains(&i) {
            assert!(s.unwrap().success(), "node {i} failed: {:?}", s);
        }
    }
}

#[test]
fn mp_agreement() {
    if is_child() {
        return child(Case::Agreement);
    }
    let o = parent(Case::Agreement, 3, &[], Duration::from_secs(300));
    assert!(!o.timed_out);
    all_ok(&o, &[]);
    assert!(o.marked_dead.is_empty());
    let log = o.shm.log();
    let tail = log.tail();
    assert!(tail < log.ops_len());
    let mut model = Fs::default();
    for i in 0..tail {
        let (op, _) = log.entry(i).expect("entry");
        model.apply_direct(op.op, op.bytes);
    }
    let want = model.hash().to_string();
    for r in &o.results {
        assert_eq!(r.as_deref(), Some(want.as_str()));
    }
    println!(
        "agreement: {} ops, data wrapped {}x",
        tail,
        log.dtail() / log.data_len()
    );
}

#[test]
fn mp_no_head_of_line_blocking() {
    if is_child() {
        return child(Case::NoHol);
    }
    let o = parent(Case::NoHol, 3, &[], Duration::from_secs(120));
    assert!(!o.timed_out);
    all_ok(&o, &[]);
    assert!(o.marked_dead.is_empty());
    println!("no-hol: {:?}", o.results);
}

#[test]
fn mp_reader_failure() {
    if is_child() {
        return child(Case::ReaderFailure);
    }
    let o = parent(Case::ReaderFailure, 3, &[2], Duration::from_secs(300));
    assert!(!o.timed_out);
    assert_eq!(o.killed, vec![2]);
    assert_eq!(o.marked_dead, vec![2]);
    all_ok(&o, &[2]);
    assert_eq!(o.results[0], o.results[1]);
    assert!(o.results[0].is_some());
    let log = o.shm.log();
    println!(
        "reader failure: head={} ({} wraps) dhead={} ({} wraps)",
        log.head(),
        log.head() / log.ops_len(),
        log.dhead(),
        log.dhead() / log.data_len()
    );
}

#[test]
fn mp_idle_node_with_heartbeat() {
    if is_child() {
        return child(Case::IdleHeartbeat);
    }
    let o = parent(Case::IdleHeartbeat, 3, &[2], Duration::from_secs(300));
    let idle = 2;
    assert!(o.marked_dead.is_empty());
    assert!(o.results[0].is_some() && o.results[1].is_some());
    assert!(!o.timed_out);
    all_ok(&o, &[idle]);
    let log = o.shm.log();
    assert!(log.head() > 2 * log.ops_len());
}

#[test]
fn mp_node_without_heartbeat_is_marked_dead() {
    if is_child() {
        return child(Case::NoHeartbeat);
    }
    let o = parent(Case::NoHeartbeat, 3, &[2], Duration::from_secs(300));
    assert!(!o.timed_out);
    assert_eq!(o.marked_dead, vec![2]);
    all_ok(&o, &[2]);
    assert!(o.results[0].is_some() && o.results[1].is_some());
    let log = o.shm.log();
    assert_eq!(log.heartbeat_count(2), 0);
    assert!(log.head() > 2 * log.ops_len());
    assert!(log.dhead() > 2 * log.data_len());
}
