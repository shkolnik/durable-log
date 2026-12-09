//! A simulated page cache and disk (spec 16). Feature `fault-injection` only.
//!
//! Writes go to the cache and mark 512-byte sectors dirty. `sync_data` copies a file's dirty sectors to disk. A failed
//! `sync_data` (injected) marks them clean without copying. Namespace changes (create, rename, remove) are durable
//! only after `sync_dir` of the parent. See the implementation plan, gate 1 unit C, for every rule.
//!
//! Model notes:
//! - The namespace has two views: the cached one (what calls see) and the durable one. Each create, rename or
//!   remove changes the cached view at once and is queued as a pending operation of its parent directory (a rename
//!   is queued under the target's parent). `sync_dir` applies that directory's queue to the durable view.
//! - File data lives per inode: a cache, a disk copy and a set of dirty sectors. Files only grow.
//! - Power loss keeps, per file, a seeded subset of dirty sectors (and of sectors a failed sync left clean), and per
//!   directory a seeded prefix of its queue. With [`UnlinkLoss::AnySubset`] the unlinks in a queue are kept as a
//!   seeded arbitrary subset instead, each on its own: recovery must not rely on their order (spec 8.5c). With
//!   [`UnlinkLoss::AnySubsetAndMkdirs`] each directory creation in a queue is also kept on its own coin flip, so a
//!   later rename can survive without an earlier mkdir in the same directory. POSIX gives no order between unsynced
//!   namespace operations, and btrfs showed this one (gate 4). A seeded choice per file may also keep the cached
//!   length, with zeros where sectors were not kept. Entries whose parent directory is not durable are dropped. Then
//!   the cache becomes the disk.
//! - A crash point that fires on a write first applies a seeded prefix of it (none, all, or in between).
//! - Sessions: `SimStorage::session` captures the current epoch. Every call through a session or file handle from an
//!   older epoch fails with "killed" and is not counted. The root `SimStorage` is unchecked, for test drivers, but
//!   file handles opened through it still die with a crash. Journals under test get a session, never the root.
//! - The root (`/`, or the empty path) always exists and is durable. Renaming a directory is not supported.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use super::{LockGuard, OpenMode, Storage, StorageFile};

/// What happens at a crash point.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Crash {
    Kill,
    PowerLoss(u64),
}

/// Which un-fsynced unlinks a power loss keeps.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum UnlinkLoss {
    /// Like every other directory operation: a seeded prefix of each directory's queue.
    Prefix,
    /// A seeded arbitrary subset of each directory's unlinks, whatever their order. The other operations still
    /// keep a seeded prefix, and the choices for file data are the same as with `Prefix` for the same seed.
    AnySubset,
    /// `AnySubset`, and each directory creation (mkdir) of a queue is kept or lost on its own coin flip, whatever
    /// its place in the queue. The unlink choices and every other choice equal `AnySubset`'s for the same seed.
    AnySubsetAndMkdirs,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum SimOp {
    Write,
    SyncData,
    SyncDir,
    Rename,
    Remove,
    Create,
    Read,
    Open,
}

const SECTOR: u64 = 512;
const TRACE_LEN: usize = 10_000;
const ENOSPC: i32 = 28;
const EBADF: i32 = 9;

type Ino = u64;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Node {
    Dir,
    File(Ino),
}

#[derive(Clone, Debug)]
enum DirOp {
    Create(PathBuf, Node),
    Remove(PathBuf),
    Rename { from: PathBuf, to: PathBuf, node: Node },
}

#[derive(Clone, Default)]
struct Inode {
    cache: Vec<u8>,
    disk: Vec<u8>,
    /// Sector indexes written since the last sync.
    dirty: BTreeSet<u64>,
    /// Sectors that were dirty when a sync failed: clean in the cache, missing from the disk, but a power loss may
    /// still keep some (the failed sync may have written them). A later sync of the sector drops it from here.
    failed: BTreeSet<u64>,
}

struct Fault {
    op: SimOp,
    path: String,
    kind: io::ErrorKind,
    once: bool,
    /// The call's path must equal `path`, not just contain it.
    exact: bool,
}

#[derive(Default)]
struct Model {
    cached: BTreeMap<PathBuf, Node>,
    durable: BTreeMap<PathBuf, Node>,
    pending: BTreeMap<PathBuf, Vec<DirOp>>,
    inodes: BTreeMap<Ino, Inode>,
    next_ino: Ino,
    /// Bumped by every kill and power loss; handles from an older generation are dead.
    epoch: u64,
    /// Locked inode -> lock id.
    locks: HashMap<Ino, u64>,
    next_lock: u64,
    faults: Vec<Fault>,
    short_write: Option<(String, usize)>,
    /// Calls left until the crash, and its kind.
    crash: Option<(u64, Crash)>,
    counts: HashMap<SimOp, u64>,
    /// Every counted call; seeds the tear of a write at a `Crash::Kill` point.
    calls: u64,
    handles: usize,
    trace: VecDeque<String>,
    fs_type: SimFsType,
}

/// What `fs_type` answers; `sim` unless a test sets it.
struct SimFsType(Option<String>);

impl Default for SimFsType {
    fn default() -> Self {
        SimFsType(Some("sim".to_string()))
    }
}

/// splitmix64: small, deterministic and good enough for choosing subsets.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn norm(p: &Path) -> PathBuf {
    p.components().collect()
}

fn parent_of(p: &Path) -> PathBuf {
    p.parent().unwrap_or(Path::new("")).to_path_buf()
}

fn is_root(p: &Path) -> bool {
    p.as_os_str().is_empty() || p.parent().is_none()
}

fn killed() -> io::Error {
    io::Error::other("killed")
}

fn injected(kind: io::ErrorKind) -> io::Error {
    if kind == io::ErrorKind::StorageFull {
        io::Error::from_raw_os_error(ENOSPC)
    } else {
        io::Error::new(kind, "injected fault")
    }
}

fn lock(m: &Mutex<Model>) -> MutexGuard<'_, Model> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Drops entries whose parent is not a directory in the view. Parents sort before their children.
fn prune(ns: &mut BTreeMap<PathBuf, Node>) {
    let mut kept = BTreeMap::new();
    for (p, n) in ns.iter() {
        let parent = parent_of(p);
        if is_root(&parent) || kept.get(&parent) == Some(&Node::Dir) {
            kept.insert(p.clone(), *n);
        }
    }
    *ns = kept;
}

fn apply(ns: &mut BTreeMap<PathBuf, Node>, op: &DirOp) {
    match op {
        DirOp::Create(p, n) => {
            ns.insert(p.clone(), *n);
        }
        DirOp::Remove(p) => {
            ns.remove(p);
        }
        DirOp::Rename { from, to, node } => {
            if ns.get(from) == Some(node) {
                ns.remove(from);
            }
            ns.insert(to.clone(), *node);
        }
    }
}

fn mark_dirty(f: &mut Inode, start: u64, end: u64) {
    if end > start {
        f.dirty.extend(start / SECTOR..=(end - 1) / SECTOR);
    }
}

impl Model {
    fn lookup(&self, p: &Path) -> Option<Node> {
        if is_root(p) { Some(Node::Dir) } else { self.cached.get(p).copied() }
    }

    /// Records a call and decides its fate. `Err`: the call fails at once (dead session or handle, or crash point).
    /// `Ok(Some(e))`: an injected fault; the caller applies its side effect and returns `e`. `epoch`: the caller's
    /// session or handle epoch, `None` for the unchecked root. `write`: for a write to a writable file, the inode,
    /// bytes and offset, so a crash point can tear it.
    fn begin(
        &mut self,
        desc: String,
        ops: &[SimOp],
        paths: &[&Path],
        epoch: Option<u64>,
        write: Option<(Ino, &[u8], u64)>,
    ) -> io::Result<Option<io::Error>> {
        if self.trace.len() == TRACE_LEN {
            self.trace.pop_front();
        }
        self.trace.push_back(desc);
        // Dead calls are traced but not counted, and never reach a crash point.
        if epoch.is_some_and(|g| g != self.epoch) {
            self.note("dead");
            return Err(killed());
        }
        self.calls += 1;
        for op in ops {
            *self.counts.entry(*op).or_default() += 1;
        }
        if let Some((n, then)) = self.crash {
            if n <= 1 {
                self.crash = None;
                self.note("crash point");
                if let Some((ino, buf, offset)) = write {
                    self.tear(then, ino, buf, offset);
                }
                match then {
                    Crash::Kill => self.kill(),
                    Crash::PowerLoss(seed) => self.power_loss(seed, UnlinkLoss::Prefix),
                }
                return Err(killed());
            }
            self.crash = Some((n - 1, then));
        }
        let hit = self.faults.iter().position(|f| {
            ops.contains(&f.op)
                && paths.iter().any(|p| {
                    let p = p.to_string_lossy();
                    if f.exact { p == f.path } else { p.contains(f.path.as_str()) }
                })
        });
        if let Some(i) = hit {
            let kind = self.faults[i].kind;
            if self.faults[i].once {
                self.faults.remove(i);
            }
            self.note("injected fault");
            return Ok(Some(injected(kind)));
        }
        Ok(None)
    }

    /// Applies a seeded prefix of a write cut short by a crash: none, all, or a length in between. The seed is the
    /// power loss seed, or for a kill the number of calls so far.
    fn tear(&mut self, then: Crash, ino: Ino, buf: &[u8], offset: u64) {
        let seed = match then {
            Crash::PowerLoss(seed) => seed,
            Crash::Kill => self.calls,
        };
        let mut rng = Rng(seed ^ 0x7465_6172_5f77_7269);
        let len = buf.len() as u64;
        let keep = match rng.below(4) {
            0 => 0,
            1 => len,
            _ => rng.below(len + 1),
        } as usize;
        if keep > 0 {
            self.write(ino, &buf[..keep], offset);
        }
        self.note(&format!("torn write kept {keep} of {len}"));
    }

    fn note(&mut self, s: &str) {
        if let Some(last) = self.trace.back_mut() {
            last.push_str(" -> ");
            last.push_str(s);
        }
    }

    fn check_parent(&self, p: &Path) -> io::Result<PathBuf> {
        let parent = parent_of(p);
        match self.lookup(&parent) {
            Some(Node::Dir) => Ok(parent),
            Some(Node::File(_)) => Err(io::Error::from(io::ErrorKind::NotADirectory)),
            None => Err(io::Error::from(io::ErrorKind::NotFound)),
        }
    }

    fn create(&mut self, p: &Path, node: Node) -> io::Result<()> {
        let parent = self.check_parent(p)?;
        if self.lookup(p).is_some() {
            return Err(io::Error::from(io::ErrorKind::AlreadyExists));
        }
        self.cached.insert(p.to_path_buf(), node);
        self.pending.entry(parent).or_default().push(DirOp::Create(p.to_path_buf(), node));
        Ok(())
    }

    fn new_file(&mut self, p: &Path) -> io::Result<Ino> {
        let ino = self.next_ino;
        self.create(p, Node::File(ino))?;
        self.next_ino += 1;
        self.inodes.insert(ino, Inode::default());
        Ok(ino)
    }

    fn file(&self, p: &Path) -> io::Result<Ino> {
        match self.lookup(p) {
            Some(Node::File(ino)) => Ok(ino),
            Some(Node::Dir) => Err(io::Error::from(io::ErrorKind::IsADirectory)),
            None => Err(io::Error::from(io::ErrorKind::NotFound)),
        }
    }

    fn dir(&self, p: &Path) -> io::Result<()> {
        match self.lookup(p) {
            Some(Node::Dir) => Ok(()),
            Some(Node::File(_)) => Err(io::Error::from(io::ErrorKind::NotADirectory)),
            None => Err(io::Error::from(io::ErrorKind::NotFound)),
        }
    }

    fn write(&mut self, ino: Ino, buf: &[u8], offset: u64) {
        let f = self.inodes.get_mut(&ino).expect("inode of an open file");
        let old_len = f.cache.len() as u64;
        let end = offset + buf.len() as u64;
        if end > old_len {
            f.cache.resize(end as usize, 0);
            mark_dirty(f, old_len, end);
        }
        f.cache[offset as usize..end as usize].copy_from_slice(buf);
        mark_dirty(f, offset, end);
    }

    fn sync(&mut self, ino: Ino) {
        let f = self.inodes.get_mut(&ino).expect("inode of an open file");
        let len = f.cache.len();
        f.disk.resize(len, 0);
        for s in std::mem::take(&mut f.dirty) {
            let a = (s * SECTOR) as usize;
            let b = (a + SECTOR as usize).min(len);
            if a < b {
                f.disk[a..b].copy_from_slice(&f.cache[a..b]);
            }
            f.failed.remove(&s);
        }
    }

    /// Like Linux after a failed fsync: the dirty pages stay readable, are marked clean and never reach the disk
    /// through a later sync. A power loss may still keep some of them.
    fn fail_sync(&mut self, ino: Ino) {
        let f = self.inodes.get_mut(&ino).expect("inode of an open file");
        let dirty = std::mem::take(&mut f.dirty);
        f.failed.extend(dirty);
    }

    fn kill(&mut self) {
        self.epoch += 1;
        self.locks.clear();
    }

    fn power_loss(&mut self, seed: u64, unlinks: UnlinkLoss) {
        self.kill();
        let mut rng = Rng(seed);
        // The unlink choices of `AnySubset` draw from their own stream, so every other choice equals `Prefix`'s.
        let mut coins = Rng(seed ^ 0x756e_6c69_6e6b_7321);
        // The mkdir choices of `AnySubsetAndMkdirs` draw from a third stream, so its unlink choices equal
        // `AnySubset`'s.
        let mut dir_coins = Rng(seed ^ 0x6d6b_6469_7273_2121);
        for (_, ops) in std::mem::take(&mut self.pending) {
            let k = rng.below(ops.len() as u64 + 1) as usize;
            for (i, op) in ops.iter().enumerate() {
                let keep = match (unlinks, op) {
                    (UnlinkLoss::AnySubset | UnlinkLoss::AnySubsetAndMkdirs, DirOp::Remove(_)) => coins.below(2) == 0,
                    (UnlinkLoss::AnySubsetAndMkdirs, DirOp::Create(_, Node::Dir)) => dir_coins.below(2) == 0,
                    _ => i < k,
                };
                if keep {
                    apply(&mut self.durable, op);
                }
            }
        }
        for f in self.inodes.values_mut() {
            // Keep none, all, or a random half of the dirty sectors and of those a failed sync left clean.
            let mode = rng.below(4);
            let mut candidates = std::mem::take(&mut f.dirty);
            candidates.append(&mut f.failed);
            let kept: Vec<u64> = candidates
                .into_iter()
                .filter(|_| match mode {
                    0 => false,
                    1 => true,
                    _ => rng.below(2) == 0,
                })
                .collect();
            let cache_len = f.cache.len();
            let mut len = f.disk.len();
            if let Some(&last) = kept.last() {
                len = len.max((((last + 1) * SECTOR) as usize).min(cache_len));
            }
            // The size may reach the disk without the data: extend to the cached length, zeros where not kept.
            if rng.below(4) == 0 {
                len = len.max(cache_len);
            }
            f.disk.resize(len, 0);
            for s in kept {
                let a = (s * SECTOR) as usize;
                let b = (a + SECTOR as usize).min(len);
                if a < b {
                    f.disk[a..b].copy_from_slice(&f.cache[a..b]);
                }
            }
            f.cache = f.disk.clone();
        }
        prune(&mut self.durable);
        self.cached = self.durable.clone();
        let live: BTreeSet<Ino> = self
            .durable
            .values()
            .filter_map(|n| match n {
                Node::File(ino) => Some(*ino),
                Node::Dir => None,
            })
            .collect();
        self.inodes.retain(|ino, _| live.contains(ino));
    }

    fn inode_at(&self, ns: &BTreeMap<PathBuf, Node>, p: &Path) -> Option<&Inode> {
        match ns.get(&norm(p)) {
            Some(Node::File(ino)) => self.inodes.get(ino),
            _ => None,
        }
    }
}

/// The simulated storage. Its own `Storage` calls are unchecked: they work across kills, for test drivers. A journal
/// under test gets a [`SimStorage::session`] instead, which dies with the kill or power loss that ends it.
pub struct SimStorage {
    model: Arc<Mutex<Model>>,
    root: SimSession,
}

/// `Storage` calls bound to one epoch: after a kill or power loss every call fails with "killed" and changes nothing.
/// The epoch is `None` for the root.
struct SimSession {
    model: Arc<Mutex<Model>>,
    epoch: Option<u64>,
}

impl SimStorage {
    pub fn new() -> Arc<SimStorage> {
        SimStorage::from_model(Model::default())
    }
    fn from_model(model: Model) -> Arc<SimStorage> {
        let model = Arc::new(Mutex::new(model));
        Arc::new(SimStorage { root: SimSession { model: model.clone(), epoch: None }, model })
    }
    /// A `Storage` bound to the current epoch. After the next kill or power loss, every call through it (and through
    /// files it opened) fails with "killed", is not counted and changes nothing. Build a new session to go on.
    pub fn session(self: &Arc<Self>) -> Arc<dyn Storage> {
        let epoch = self.m().epoch;
        Arc::new(SimSession { model: self.model.clone(), epoch: Some(epoch) })
    }
    fn m(&self) -> MutexGuard<'_, Model> {
        lock(&self.model)
    }
    /// Every session and handle made so far fails later calls; locks are released; the cache is kept, still dirty.
    pub fn kill(&self) {
        self.m().kill();
    }
    /// Kill, then keep a seeded subset of unsynced sectors per file (dirty, or left clean by a failed sync), maybe the
    /// cached file length with zeros where sectors were not kept, and a seeded prefix-closed subset of unsynced
    /// directory operations; the cache becomes the disk. It equals `power_loss_with(seed, UnlinkLoss::Prefix)`.
    pub fn power_loss(&self, seed: u64) {
        self.power_loss_with(seed, UnlinkLoss::Prefix);
    }
    /// `power_loss`, with a choice of which un-fsynced unlinks survive: a seeded prefix of each directory's queue,
    /// as for every other operation, or a seeded arbitrary subset of each directory's unlinks (and, with
    /// `AnySubsetAndMkdirs`, of its mkdirs).
    pub fn power_loss_with(&self, seed: u64, unlinks: UnlinkLoss) {
        self.m().power_loss(seed, unlinks);
    }
    /// At the n-th counted storage call from now, that call fails and the crash happens. A write cut by the crash
    /// first applies a seeded prefix of its bytes. Calls through dead sessions or handles are not counted.
    pub fn crash_at_op(&self, n: u64, then: Crash) {
        assert!(n >= 1, "crash_at_op counts from 1");
        self.m().crash = Some((n, then));
    }
    /// One shot.
    pub fn fail_next(&self, op: SimOp, path_contains: &str, kind: io::ErrorKind) {
        self.m().faults.push(Fault { op, path: path_contains.to_string(), kind, once: true, exact: false });
    }
    /// One shot, on a call whose path is exactly `path`. The open of a directory for its sync
    /// (`open_and_sync_dir`) is an `Open` call on the directory's path.
    pub fn fail_next_at(&self, op: SimOp, path: &Path, kind: io::ErrorKind) {
        let path = norm(path).to_string_lossy().into_owned();
        self.m().faults.push(Fault { op, path, kind, once: true, exact: true });
    }
    /// Until `clear_faults`.
    pub fn fail_while(&self, op: SimOp, path_contains: &str, kind: io::ErrorKind) {
        self.m().faults.push(Fault { op, path: path_contains.to_string(), kind, once: false, exact: false });
    }
    pub fn clear_faults(&self) {
        let mut m = self.m();
        m.faults.clear();
        m.short_write = None;
    }
    pub fn short_write_next(&self, path_contains: &str, keep: usize) {
        self.m().short_write = Some((path_contains.to_string(), keep));
    }
    /// In cache and on disk.
    pub fn flip_bit(&self, path: &Path, offset: u64, bit: u8) {
        let mut m = self.m();
        let ino = m.file(&norm(path)).expect("flip_bit: no such file");
        let f = m.inodes.get_mut(&ino).expect("inode");
        let (o, mask) = (offset as usize, 1u8 << (bit % 8));
        assert!(o < f.cache.len() || o < f.disk.len(), "flip_bit: offset past the end");
        if let Some(b) = f.cache.get_mut(o) {
            *b ^= mask;
        }
        if let Some(b) = f.disk.get_mut(o) {
            *b ^= mask;
        }
    }
    /// The durable bytes.
    pub fn read_disk(&self, path: &Path) -> Option<Vec<u8>> {
        let m = self.m();
        let mut durable = m.durable.clone();
        prune(&mut durable);
        m.inode_at(&durable, path).map(|f| f.disk.clone())
    }
    /// A new model whose cache and disk are both this model's disk.
    pub fn disk_snapshot(&self) -> Arc<SimStorage> {
        let m = self.m();
        let mut ns = m.durable.clone();
        prune(&mut ns);
        let mut inodes = BTreeMap::new();
        for n in ns.values() {
            if let Node::File(ino) = n {
                let disk = m.inodes[ino].disk.clone();
                inodes.insert(*ino, Inode { cache: disk.clone(), disk, ..Inode::default() });
            }
        }
        let fs_type = SimFsType(m.fs_type.0.clone());
        let model =
            Model { cached: ns.clone(), durable: ns, inodes, next_ino: m.next_ino, fs_type, ..Model::default() };
        SimStorage::from_model(model)
    }
    /// The filesystem type every path reports from now on; `None` for an unknown one. The default is `sim`.
    pub fn set_fs_type(&self, fs_type: Option<&str>) {
        self.m().fs_type = SimFsType(fs_type.map(str::to_string));
    }
    pub fn read_cache(&self, path: &Path) -> Option<Vec<u8>> {
        let m = self.m();
        m.inode_at(&m.cached, path).map(|f| f.cache.clone())
    }
    pub fn op_count(&self, op: SimOp) -> u64 {
        self.m().counts.get(&op).copied().unwrap_or(0)
    }
    /// Live `StorageFile` handles.
    pub fn open_handles(&self) -> usize {
        self.m().handles
    }
    /// The last 10,000 calls, for failure dumps.
    pub fn trace(&self) -> Vec<String> {
        self.m().trace.iter().cloned().collect()
    }
}

impl Storage for SimStorage {
    fn create_dir(&self, path: &Path) -> io::Result<()> {
        self.root.create_dir(path)
    }
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Arc<dyn StorageFile>> {
        self.root.open(path, mode)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.root.rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.root.remove_file(path)
    }
    fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
        self.root.list(dir)
    }
    fn exists(&self, path: &Path) -> io::Result<bool> {
        self.root.exists(path)
    }
    fn is_dir(&self, path: &Path) -> io::Result<bool> {
        self.root.is_dir(path)
    }
    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        self.root.sync_dir(dir)
    }
    fn open_and_sync_dir(&self, dir: &Path) -> io::Result<io::Result<()>> {
        self.root.open_and_sync_dir(dir)
    }
    fn try_lock(&self, path: &Path) -> io::Result<Box<dyn LockGuard>> {
        self.root.try_lock(path)
    }
    fn fs_type(&self, path: &Path) -> Option<String> {
        self.root.fs_type(path)
    }
}

impl Storage for SimSession {
    fn create_dir(&self, path: &Path) -> io::Result<()> {
        let p = norm(path);
        let mut m = lock(&self.model);
        if let Some(e) = m.begin(format!("create_dir {}", p.display()), &[SimOp::Create], &[&p], self.epoch, None)? {
            return Err(e);
        }
        m.create(&p, Node::Dir)
    }
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Arc<dyn StorageFile>> {
        let p = norm(path);
        let mut m = lock(&self.model);
        let ops: &[SimOp] = match mode {
            OpenMode::CreateNew => &[SimOp::Open, SimOp::Create],
            _ => &[SimOp::Open],
        };
        if let Some(e) = m.begin(format!("open {} {mode:?}", p.display()), ops, &[&p], self.epoch, None)? {
            return Err(e);
        }
        let ino = match mode {
            OpenMode::CreateNew => m.new_file(&p)?,
            OpenMode::Read | OpenMode::ReadWrite => m.file(&p)?,
        };
        m.handles += 1;
        let epoch = m.epoch;
        Ok(Arc::new(SimFile { model: self.model.clone(), path: p, ino, epoch, writable: mode != OpenMode::Read }))
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let (from, to) = (norm(from), norm(to));
        let mut m = lock(&self.model);
        let desc = format!("rename {} {}", from.display(), to.display());
        if let Some(e) = m.begin(desc, &[SimOp::Rename], &[&from, &to], self.epoch, None)? {
            return Err(e);
        }
        let ino = m.file(&from).map_err(|e| {
            if e.kind() == io::ErrorKind::IsADirectory {
                io::Error::new(io::ErrorKind::Unsupported, "sim: renaming a directory")
            } else {
                e
            }
        })?;
        let parent = m.check_parent(&to)?;
        if m.lookup(&to) == Some(Node::Dir) {
            return Err(io::Error::from(io::ErrorKind::IsADirectory));
        }
        if from == to {
            return Ok(());
        }
        let node = Node::File(ino);
        m.cached.remove(&from);
        m.cached.insert(to.clone(), node);
        m.pending.entry(parent).or_default().push(DirOp::Rename { from, to, node });
        Ok(())
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        let p = norm(path);
        let mut m = lock(&self.model);
        if let Some(e) = m.begin(format!("remove {}", p.display()), &[SimOp::Remove], &[&p], self.epoch, None)? {
            return Err(e);
        }
        m.file(&p)?;
        m.cached.remove(&p);
        m.pending.entry(parent_of(&p)).or_default().push(DirOp::Remove(p));
        Ok(())
    }
    fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
        let p = norm(dir);
        let mut m = lock(&self.model);
        if let Some(e) = m.begin(format!("list {}", p.display()), &[], &[&p], self.epoch, None)? {
            return Err(e);
        }
        m.dir(&p)?;
        let mut names: Vec<String> = m
            .cached
            .keys()
            .filter(|k| parent_of(k) == p && !is_root(k))
            .filter_map(|k| k.file_name().map(|n| n.to_string_lossy().into_owned()))
            .collect();
        names.sort();
        Ok(names)
    }
    fn exists(&self, path: &Path) -> io::Result<bool> {
        let p = norm(path);
        let mut m = lock(&self.model);
        if let Some(e) = m.begin(format!("exists {}", p.display()), &[], &[&p], self.epoch, None)? {
            return Err(e);
        }
        Ok(m.lookup(&p).is_some())
    }
    fn is_dir(&self, path: &Path) -> io::Result<bool> {
        let p = norm(path);
        let mut m = lock(&self.model);
        if let Some(e) = m.begin(format!("is_dir {}", p.display()), &[], &[&p], self.epoch, None)? {
            return Err(e);
        }
        Ok(m.lookup(&p) == Some(Node::Dir))
    }
    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        let p = norm(dir);
        let mut m = lock(&self.model);
        if let Some(e) = m.begin(format!("sync_dir {}", p.display()), &[SimOp::SyncDir], &[&p], self.epoch, None)? {
            return Err(e);
        }
        m.dir(&p)?;
        let ops = m.pending.remove(&p).unwrap_or_default();
        for op in &ops {
            apply(&mut m.durable, op);
        }
        Ok(())
    }
    /// An `Open` call on `dir` (a counted call of its own), then `sync_dir`.
    fn open_and_sync_dir(&self, dir: &Path) -> io::Result<io::Result<()>> {
        let p = norm(dir);
        {
            let mut m = lock(&self.model);
            if let Some(e) = m.begin(format!("open_dir {}", p.display()), &[SimOp::Open], &[&p], self.epoch, None)? {
                return Err(e);
            }
            m.dir(&p)?;
        }
        Ok(self.sync_dir(dir))
    }
    fn try_lock(&self, path: &Path) -> io::Result<Box<dyn LockGuard>> {
        let p = norm(path);
        let mut m = lock(&self.model);
        if let Some(e) = m.begin(format!("try_lock {}", p.display()), &[SimOp::Open], &[&p], self.epoch, None)? {
            return Err(e);
        }
        let ino = match m.lookup(&p) {
            None => m.new_file(&p)?,
            Some(_) => m.file(&p)?,
        };
        if m.locks.contains_key(&ino) {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
        let id = m.next_lock;
        m.next_lock += 1;
        m.locks.insert(ino, id);
        Ok(Box::new(SimLock { model: self.model.clone(), ino, id }))
    }
    fn fs_type(&self, path: &Path) -> Option<String> {
        let p = norm(path);
        let mut m = lock(&self.model);
        m.begin(format!("fs_type {}", p.display()), &[], &[&p], self.epoch, None).ok()?;
        m.fs_type.0.clone()
    }
}

struct SimLock {
    model: Arc<Mutex<Model>>,
    ino: Ino,
    id: u64,
}

impl LockGuard for SimLock {}

impl Drop for SimLock {
    fn drop(&mut self) {
        let mut m = lock(&self.model);
        // A kill released this lock already; never release a later holder's lock.
        if m.locks.get(&self.ino) == Some(&self.id) {
            m.locks.remove(&self.ino);
        }
    }
}

struct SimFile {
    model: Arc<Mutex<Model>>,
    path: PathBuf,
    ino: Ino,
    epoch: u64,
    writable: bool,
}

impl SimFile {
    fn read(&self, op: &str, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        let mut m = lock(&self.model);
        let desc = format!("{op} {} @{offset}+{}", self.path.display(), buf.len());
        if let Some(e) = m.begin(desc, &[SimOp::Read], &[&self.path], Some(self.epoch), None)? {
            return Err(e);
        }
        let cache = &m.inodes[&self.ino].cache;
        let start = (offset as usize).min(cache.len());
        let n = buf.len().min(cache.len() - start);
        buf[..n].copy_from_slice(&cache[start..start + n]);
        Ok(n)
    }
}

impl StorageFile for SimFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        self.read("read_at", buf, offset)
    }
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        if self.read("read_exact_at", buf, offset)? < buf.len() {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
        }
        Ok(())
    }
    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        let mut m = lock(&self.model);
        let desc = format!("write {} @{offset}+{}", self.path.display(), buf.len());
        let tear = self.writable.then_some((self.ino, buf, offset));
        if let Some(e) = m.begin(desc, &[SimOp::Write], &[&self.path], Some(self.epoch), tear)? {
            return Err(e);
        }
        if !self.writable {
            return Err(io::Error::from_raw_os_error(EBADF));
        }
        let short = match &m.short_write {
            Some((s, keep)) if self.path.to_string_lossy().contains(s.as_str()) => Some(*keep),
            _ => None,
        };
        if let Some(keep) = short {
            m.short_write = None;
            m.note("short write");
            let keep = keep.min(buf.len());
            m.write(self.ino, &buf[..keep], offset);
            return Err(io::Error::new(io::ErrorKind::WriteZero, "injected short write"));
        }
        m.write(self.ino, buf, offset);
        Ok(())
    }
    fn sync_data(&self) -> io::Result<()> {
        let mut m = lock(&self.model);
        let desc = format!("sync_data {}", self.path.display());
        if let Some(e) = m.begin(desc, &[SimOp::SyncData], &[&self.path], Some(self.epoch), None)? {
            m.fail_sync(self.ino);
            return Err(e);
        }
        m.sync(self.ino);
        Ok(())
    }
    fn len(&self) -> io::Result<u64> {
        let mut m = lock(&self.model);
        if let Some(e) = m.begin(format!("len {}", self.path.display()), &[], &[&self.path], Some(self.epoch), None)? {
            return Err(e);
        }
        Ok(m.inodes[&self.ino].cache.len() as u64)
    }
}

impl Drop for SimFile {
    fn drop(&mut self) {
        lock(&self.model).handles -= 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const UNLINKS: u64 = 6;

    fn seg(i: u64) -> PathBuf {
        PathBuf::from(format!("/d/{i}"))
    }

    /// Files 1 to 6 synced and named durably, then unlinked in order without a directory sync, then a create after
    /// the unlinks in the same queue. A data file has synced sectors and unsynced rewrites.
    fn scenario() -> Arc<SimStorage> {
        let sim = SimStorage::new();
        sim.create_dir(Path::new("/d")).unwrap();
        sim.sync_dir(Path::new("/")).unwrap();
        for i in 1..=UNLINKS {
            sim.open(&seg(i), OpenMode::CreateNew).unwrap().sync_data().unwrap();
        }
        let data = sim.open(Path::new("/d/data"), OpenMode::CreateNew).unwrap();
        data.write_all_at(&[1; 4 * SECTOR as usize], 0).unwrap();
        data.sync_data().unwrap();
        sim.sync_dir(Path::new("/d")).unwrap();
        data.write_all_at(&[2; 4 * SECTOR as usize], 0).unwrap();
        for i in 1..=UNLINKS {
            sim.remove_file(&seg(i)).unwrap();
        }
        sim.open(Path::new("/d/new"), OpenMode::CreateNew).unwrap();
        sim
    }

    /// The unlinks a power loss kept, whether the create after them was kept, and the data file's disk bytes.
    fn outcome(sim: &SimStorage) -> (Vec<u64>, bool, Vec<u8>) {
        let names = sim.list(Path::new("/d")).unwrap();
        let unlinked = (1..=UNLINKS).filter(|i| !names.contains(&i.to_string())).collect();
        (unlinked, names.contains(&"new".to_string()), sim.read_disk(Path::new("/d/data")).unwrap())
    }

    #[test]
    fn power_loss_with_prefix_equals_power_loss() {
        for seed in 0..200 {
            let (a, b) = (scenario(), scenario());
            a.power_loss(seed);
            b.power_loss_with(seed, UnlinkLoss::Prefix);
            let out = outcome(&a);
            assert_eq!(out, outcome(&b), "seed {seed}");
            // A prefix: the unlinks kept are 1 to n, and the create is kept only after all of them.
            let n = out.0.len() as u64;
            assert_eq!(out.0, (1..=n).collect::<Vec<_>>(), "seed {seed}");
            assert!(!out.1 || n == UNLINKS, "seed {seed}");
        }
    }

    #[test]
    fn power_loss_with_any_subset_keeps_a_seeded_subset_of_unlinks() {
        let mut later_without_earlier = 0;
        let mut sizes = BTreeSet::new();
        for seed in 0..200 {
            let (any, again, prefix) = (scenario(), scenario(), scenario());
            any.power_loss_with(seed, UnlinkLoss::AnySubset);
            again.power_loss_with(seed, UnlinkLoss::AnySubset);
            prefix.power_loss_with(seed, UnlinkLoss::Prefix);
            let (unlinked, new, data) = outcome(&any);
            assert_eq!((unlinked.clone(), new, data.clone()), outcome(&again), "seed {seed}: not deterministic");
            // Only the unlinks differ from `Prefix`: the create and the file data are the same.
            let (_, prefix_new, prefix_data) = outcome(&prefix);
            assert_eq!((new, data), (prefix_new, prefix_data), "seed {seed}");
            if unlinked.iter().enumerate().any(|(i, &id)| id != i as u64 + 1) {
                later_without_earlier += 1;
            }
            sizes.insert(unlinked.len());
        }
        assert!(later_without_earlier > 0, "no seed kept a later unlink and dropped an earlier one");
        assert_eq!(sizes, (0..=UNLINKS as usize).collect::<BTreeSet<_>>(), "not every subset size occurs");
    }

    #[test]
    fn a_directory_sync_makes_every_unlink_durable_in_both_modes() {
        for unlinks in [UnlinkLoss::Prefix, UnlinkLoss::AnySubset] {
            let sim = scenario();
            sim.sync_dir(Path::new("/d")).unwrap();
            sim.power_loss_with(5, unlinks);
            let (unlinked, new, _) = outcome(&sim);
            assert_eq!((unlinked, new), ((1..=UNLINKS).collect(), true), "{unlinks:?}");
        }
    }

    const MKDIRS: u64 = 4;

    /// `/d` durable with a synced file `old`; then, unsynced in `/d`'s queue: mkdirs `m1` to `m4`, and a rename of
    /// `old` to `new` after them (a create then commit, as a journal create does).
    fn mkdir_scenario() -> Arc<SimStorage> {
        let sim = SimStorage::new();
        sim.create_dir(Path::new("/d")).unwrap();
        sim.sync_dir(Path::new("/")).unwrap();
        sim.open(Path::new("/d/old"), OpenMode::CreateNew).unwrap().sync_data().unwrap();
        sim.sync_dir(Path::new("/d")).unwrap();
        for i in 1..=MKDIRS {
            sim.create_dir(&PathBuf::from(format!("/d/m{i}"))).unwrap();
        }
        sim.rename(Path::new("/d/old"), Path::new("/d/new")).unwrap();
        sim
    }

    /// The mkdirs a power loss kept, and whether it kept the rename.
    fn mkdir_outcome(sim: &SimStorage) -> (Vec<u64>, bool) {
        let names = sim.list(Path::new("/d")).unwrap();
        let kept = (1..=MKDIRS).filter(|i| names.contains(&format!("m{i}"))).collect();
        (kept, names.contains(&"new".to_string()))
    }

    /// `AnySubsetAndMkdirs` keeps each mkdir on its own: over the seeds, some keep the rename and drop an earlier
    /// mkdir, which `Prefix` and `AnySubset` never do. Its unlink and data choices equal `AnySubset`'s.
    #[test]
    fn power_loss_with_any_subset_and_mkdirs_keeps_each_mkdir_on_its_own() {
        let mut rename_without_mkdir = 0;
        let mut sizes = BTreeSet::new();
        for seed in 0..200 {
            let (a, again) = (mkdir_scenario(), mkdir_scenario());
            a.power_loss_with(seed, UnlinkLoss::AnySubsetAndMkdirs);
            again.power_loss_with(seed, UnlinkLoss::AnySubsetAndMkdirs);
            let (kept, renamed) = mkdir_outcome(&a);
            assert_eq!((kept.clone(), renamed), mkdir_outcome(&again), "seed {seed}: not deterministic");
            if renamed && kept.len() < MKDIRS as usize {
                rename_without_mkdir += 1;
            }
            sizes.insert(kept.len());
            for unlinks in [UnlinkLoss::Prefix, UnlinkLoss::AnySubset] {
                let b = mkdir_scenario();
                b.power_loss_with(seed, unlinks);
                let (kept, renamed) = mkdir_outcome(&b);
                assert!(!renamed || kept.len() == MKDIRS as usize, "seed {seed} {unlinks:?}: rename without a mkdir");
            }
            // Without mkdirs in the queue, the choices are exactly `AnySubset`'s.
            let (x, y) = (scenario(), scenario());
            x.power_loss_with(seed, UnlinkLoss::AnySubsetAndMkdirs);
            y.power_loss_with(seed, UnlinkLoss::AnySubset);
            assert_eq!(outcome(&x), outcome(&y), "seed {seed}");
        }
        assert!(rename_without_mkdir > 0, "no seed kept the rename and dropped an earlier mkdir");
        assert_eq!(sizes, (0..=MKDIRS as usize).collect::<BTreeSet<_>>(), "not every subset size occurs");
        // A directory sync makes every mkdir durable.
        let sim = mkdir_scenario();
        sim.sync_dir(Path::new("/d")).unwrap();
        sim.power_loss_with(5, UnlinkLoss::AnySubsetAndMkdirs);
        assert_eq!(mkdir_outcome(&sim), ((1..=MKDIRS).collect(), true));
    }
}
