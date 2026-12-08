//! The `generations` file (spec 5.5, 5.6).
//!
//! Header, 32 bytes: magic "DLOGGEN\0" @0 | version u16 @8 | reserved u16 @10 | crc u32 @12 (salted over 0..12 and
//! 16..32) | salt u64 @16 | reserved u64 @24. Entries, 32 bytes each from offset 32: generation u64 @0 |
//! first_seq u64 @8 | reserved 12 bytes @16 | crc u32 @28 (salted over 0..28). Little-endian.

use std::path::Path;

use crate::error::{CorruptDetail, Error, Result};
use crate::format::crc::salted;
use crate::position::Position;
use crate::storage::{OpenMode, Storage};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct GenEntry {
    pub generation: u64,
    pub first_seq: u64,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) struct Generations {
    pub salt: u64,
    pub entries: Vec<GenEntry>,
    /// The last entry on disk had a bad CRC; the next `append` writes over it.
    pub torn_tail: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum PosClass {
    Survived,
    Lost { ended_at: Option<Position> },
    Unknown,
}

impl Generations {
    /// Writes the header and syncs it.
    pub(crate) fn create(storage: &dyn Storage, path: &Path, salt: u64) -> Result<Generations> {
        let file = storage.open(path, OpenMode::CreateNew).map_err(io_err(path))?;
        file.write_all_at(&encode_header(salt), 0).map_err(io_err(path))?;
        file.sync_data().map_err(io_err(path))?;
        Ok(Generations { salt, entries: Vec::new(), torn_tail: false })
    }

    /// A bad last entry sets `torn_tail`; any other damage is `Corrupt`.
    pub(crate) fn load(storage: &dyn Storage, path: &Path) -> Result<Generations> {
        let file = storage.open(path, OpenMode::Read).map_err(io_err(path))?;
        let len = file.len().map_err(io_err(path))?;
        if len < HEADER {
            return Err(corrupt(path, 0, format!("generations file is {len} bytes, shorter than its header")));
        }
        let mut bytes = vec![0u8; len as usize];
        file.read_exact_at(&mut bytes, 0).map_err(io_err(path))?;

        let header: &[u8; 32] = bytes[0..32].try_into().unwrap();
        let salt = le_u64(header, 16);
        if &header[0..8] != MAGIC || le_u32(header, 12) != salted(salt, &[&header[0..12], &header[16..32]]) {
            return Err(corrupt(path, 0, "damaged generations header".into()));
        }
        let version = u16::from_le_bytes([header[8], header[9]]);
        if version != VERSION {
            return Err(Error::UnsupportedFormat {
                path: path.to_path_buf(),
                detail: format!("generations file version {version}"),
            });
        }

        // A partial chunk at the end is a torn entry.
        let chunks: Vec<&[u8]> = bytes[32..].chunks(ENTRY as usize).collect();
        let mut entries = Vec::with_capacity(chunks.len());
        let mut torn_tail = false;
        for (i, chunk) in chunks.iter().enumerate() {
            let offset = HEADER + ENTRY * i as u64;
            let valid = chunk.len() == ENTRY as usize && le_u32(chunk, 28) == salted(salt, &[&chunk[0..28]]);
            if !valid {
                if i + 1 == chunks.len() {
                    torn_tail = true;
                    break;
                }
                return Err(corrupt(path, offset, format!("damaged generations entry {i}")));
            }
            let e = GenEntry { generation: le_u64(chunk, 0), first_seq: le_u64(chunk, 8) };
            if entries.last().is_some_and(|prev: &GenEntry| e.generation <= prev.generation) {
                return Err(corrupt(path, offset, format!("generation {} out of order", e.generation)));
            }
            entries.push(e);
        }
        Ok(Generations { salt, entries, torn_tail })
    }

    /// Rewrites the header and every entry in place, then syncs (spec 8.2).
    pub(crate) fn rewrite(&self, storage: &dyn Storage, path: &Path) -> Result<()> {
        let mut bytes = encode_header(self.salt).to_vec();
        for e in &self.entries {
            bytes.extend_from_slice(&encode_entry(self.salt, e));
        }
        let file = storage.open(path, OpenMode::ReadWrite).map_err(io_err(path))?;
        file.write_all_at(&bytes, 0).map_err(io_err(path))?;
        file.sync_data().map_err(io_err(path))
    }

    /// Writes at `32 + 32 * entries.len()` (over a torn entry), syncs, clears `torn_tail`.
    pub(crate) fn append(&mut self, storage: &dyn Storage, path: &Path, entry: GenEntry) -> Result<()> {
        let offset = HEADER + ENTRY * self.entries.len() as u64;
        let file = storage.open(path, OpenMode::ReadWrite).map_err(io_err(path))?;
        file.write_all_at(&encode_entry(self.salt, &entry), offset).map_err(io_err(path))?;
        file.sync_data().map_err(io_err(path))?;
        self.entries.push(entry);
        self.torn_tail = false;
        Ok(())
    }

    /// The seq `Start::AtOrAfter(p)` starts at (spec 10), before the trim floor and the visible end apply. `None`
    /// when p's generation is above every entry.
    ///
    /// With `f(i)` the first seq of generation `i`: a generation not in the table maps to `f` of the lowest one
    /// above it; a seq below `f(g)` to `f(g)`; a seq at or above the next generation's first seq (a lost tail) to
    /// that first seq; any other seq to itself.
    pub(crate) fn at_or_after_target(&self, p: Position) -> Option<u64> {
        let (g, s) = p.parts();
        // Entries are strictly increasing by generation: this is the entry for g, or the lowest one above it.
        let i = self.entries.partition_point(|e| e.generation < g);
        let entry = self.entries.get(i)?;
        if entry.generation != g || s < entry.first_seq {
            return Some(entry.first_seq);
        }
        match self.entries.get(i + 1) {
            Some(next) if s >= next.first_seq => Some(next.first_seq),
            _ => Some(s),
        }
    }

    /// Unknown: no entry for the generation, seq below its first seq, or (last entry) seq at or above
    /// `current_next_seq`. Lost: a next entry exists and seq is at or above its first seq; `ended_at` is
    /// `(g, next.first_seq - 1)`, or `None` when that is below g's first seq. Otherwise Survived.
    pub(crate) fn classify(&self, position: Position, current_next_seq: u64) -> PosClass {
        let g = position.generation().get();
        let seq = position.seq();
        // Entries are strictly increasing by generation (`load` rejects anything else).
        let Ok(i) = self.entries.binary_search_by_key(&g, |e| e.generation) else {
            return PosClass::Unknown;
        };
        let entry = self.entries[i];
        if seq < entry.first_seq {
            return PosClass::Unknown;
        }
        match self.entries.get(i + 1) {
            Some(next) if seq >= next.first_seq => {
                let ended_at = next
                    .first_seq
                    .checked_sub(1)
                    .filter(|&last| last >= entry.first_seq)
                    .map(|last| Position::new(position.generation(), last));
                PosClass::Lost { ended_at }
            }
            Some(_) => PosClass::Survived,
            None if seq >= current_next_seq => PosClass::Unknown,
            None => PosClass::Survived,
        }
    }
}

const MAGIC: &[u8; 8] = b"DLOGGEN\0";
const VERSION: u16 = 1;
const HEADER: u64 = 32;
const ENTRY: u64 = 32;

fn encode_header(salt: u64) -> [u8; 32] {
    let mut b = [0u8; 32];
    b[0..8].copy_from_slice(MAGIC);
    b[8..10].copy_from_slice(&VERSION.to_le_bytes());
    b[16..24].copy_from_slice(&salt.to_le_bytes());
    let crc = salted(salt, &[&b[0..12], &b[16..32]]);
    b[12..16].copy_from_slice(&crc.to_le_bytes());
    b
}

fn encode_entry(salt: u64, e: &GenEntry) -> [u8; 32] {
    let mut b = [0u8; 32];
    b[0..8].copy_from_slice(&e.generation.to_le_bytes());
    b[8..16].copy_from_slice(&e.first_seq.to_le_bytes());
    let crc = salted(salt, &[&b[0..28]]);
    b[28..32].copy_from_slice(&crc.to_le_bytes());
    b
}

fn le_u64(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

fn le_u32(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

fn io_err(path: &Path) -> impl FnOnce(std::io::Error) -> Error + '_ {
    move |source| Error::Io { path: path.to_path_buf(), source }
}

fn corrupt(path: &Path, offset: u64, detail: String) -> Error {
    Error::Corrupt(Box::new(CorruptDetail { path: path.to_path_buf(), offset, position: None, detail }))
}

/// A minimal in-memory `Storage` for unit tests that need files. No crash model: every write is durable at once.
#[cfg(test)]
pub(crate) mod mem {
    use std::collections::{BTreeMap, BTreeSet};
    use std::io;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use crate::storage::{LockGuard, OpenMode, Storage, StorageFile};

    #[derive(Default)]
    pub(crate) struct MemFile {
        data: Mutex<Vec<u8>>,
        syncs: AtomicUsize,
    }

    impl MemFile {
        pub(crate) fn bytes(&self) -> Vec<u8> {
            self.data.lock().unwrap().clone()
        }

        pub(crate) fn set_bytes(&self, bytes: Vec<u8>) {
            *self.data.lock().unwrap() = bytes;
        }

        pub(crate) fn syncs(&self) -> usize {
            self.syncs.load(Ordering::SeqCst)
        }
    }

    impl StorageFile for MemFile {
        fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
            let data = self.data.lock().unwrap();
            let start = (offset as usize).min(data.len());
            let n = buf.len().min(data.len() - start);
            buf[..n].copy_from_slice(&data[start..start + n]);
            Ok(n)
        }

        fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
            if self.read_at(buf, offset)? == buf.len() { Ok(()) } else { Err(io::ErrorKind::UnexpectedEof.into()) }
        }

        fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
            let mut data = self.data.lock().unwrap();
            let end = offset as usize + buf.len();
            if data.len() < end {
                data.resize(end, 0);
            }
            data[offset as usize..end].copy_from_slice(buf);
            Ok(())
        }

        fn sync_data(&self) -> io::Result<()> {
            self.syncs.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn len(&self) -> io::Result<u64> {
            Ok(self.data.lock().unwrap().len() as u64)
        }
    }

    struct MemLock;
    impl LockGuard for MemLock {}

    #[derive(Default)]
    pub(crate) struct MemStorage {
        files: Mutex<BTreeMap<PathBuf, Arc<MemFile>>>,
        dirs: Mutex<BTreeSet<PathBuf>>,
    }

    impl MemStorage {
        pub(crate) fn file(&self, path: &Path) -> Arc<MemFile> {
            self.files.lock().unwrap()[path].clone()
        }
    }

    impl Storage for MemStorage {
        fn create_dir(&self, path: &Path) -> io::Result<()> {
            if self.dirs.lock().unwrap().insert(path.to_path_buf()) {
                Ok(())
            } else {
                Err(io::ErrorKind::AlreadyExists.into())
            }
        }

        fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Arc<dyn StorageFile>> {
            let mut files = self.files.lock().unwrap();
            match (mode, files.get(path)) {
                (OpenMode::CreateNew, Some(_)) => Err(io::ErrorKind::AlreadyExists.into()),
                (OpenMode::CreateNew, None) => {
                    let f = Arc::new(MemFile::default());
                    files.insert(path.to_path_buf(), f.clone());
                    Ok(f)
                }
                (_, Some(f)) => Ok(f.clone()),
                (_, None) => Err(io::ErrorKind::NotFound.into()),
            }
        }

        fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
            let mut files = self.files.lock().unwrap();
            let f = files.remove(from).ok_or(io::ErrorKind::NotFound)?;
            files.insert(to.to_path_buf(), f);
            Ok(())
        }

        fn remove_file(&self, path: &Path) -> io::Result<()> {
            self.files.lock().unwrap().remove(path).map(|_| ()).ok_or(io::ErrorKind::NotFound.into())
        }

        fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
            let files = self.files.lock().unwrap();
            let dirs = self.dirs.lock().unwrap();
            let mut names: Vec<String> = files
                .keys()
                .chain(dirs.iter())
                .filter(|p| p.parent() == Some(dir))
                .filter_map(|p| p.file_name()?.to_str().map(str::to_owned))
                .collect();
            names.sort();
            Ok(names)
        }

        fn exists(&self, path: &Path) -> io::Result<bool> {
            Ok(self.files.lock().unwrap().contains_key(path) || self.dirs.lock().unwrap().contains(path))
        }

        fn is_dir(&self, path: &Path) -> io::Result<bool> {
            Ok(self.dirs.lock().unwrap().contains(path))
        }

        fn sync_dir(&self, _dir: &Path) -> io::Result<()> {
            Ok(())
        }

        fn try_lock(&self, _path: &Path) -> io::Result<Box<dyn LockGuard>> {
            Ok(Box::new(MemLock))
        }

        fn fs_type(&self, _path: &Path) -> Option<String> {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::mem::MemStorage;
    use super::*;
    use crate::position::Generation;

    const SALT: u64 = 0x5a17_5a17_5a17_5a17;

    fn path() -> &'static Path {
        Path::new("/j/generations")
    }

    fn entry(generation: u64, first_seq: u64) -> GenEntry {
        GenEntry { generation, first_seq }
    }

    /// A file with three entries.
    fn three(storage: &MemStorage) -> Generations {
        let mut g = Generations::create(storage, path(), SALT).unwrap();
        for e in [entry(1, 1), entry(2, 101), entry(3, 150)] {
            g.append(storage, path(), e).unwrap();
        }
        g
    }

    #[test]
    fn generations_create_load_append() {
        let storage = MemStorage::default();
        let mut g = Generations::create(&storage, path(), SALT).unwrap();
        assert_eq!(g, Generations { salt: SALT, entries: vec![], torn_tail: false });
        let file = storage.file(path());
        assert_eq!(file.bytes().len(), 32);
        assert_eq!(&file.bytes()[0..8], b"DLOGGEN\0");
        assert!(file.syncs() >= 1, "create syncs");
        assert_eq!(Generations::load(&storage, path()).unwrap(), g);

        let syncs = file.syncs();
        g.append(&storage, path(), entry(1, 1)).unwrap();
        g.append(&storage, path(), entry(2, 50)).unwrap();
        assert_eq!(file.syncs(), syncs + 2, "each append syncs");
        assert_eq!(file.bytes().len(), 32 + 2 * 32);
        let loaded = Generations::load(&storage, path()).unwrap();
        assert_eq!(loaded, Generations { salt: SALT, entries: vec![entry(1, 1), entry(2, 50)], torn_tail: false });

        // rewrite leaves the same bytes and syncs.
        let before = file.bytes();
        let syncs = file.syncs();
        loaded.rewrite(&storage, path()).unwrap();
        assert_eq!(file.bytes(), before);
        assert_eq!(file.syncs(), syncs + 1);

        // create over an existing file fails with an Io error naming the path.
        match Generations::create(&storage, path(), SALT) {
            Err(Error::Io { path: p, .. }) => assert_eq!(p, path()),
            other => panic!("expected Io, got {:?}", other.map(|_| ())),
        }
        match Generations::load(&storage, Path::new("/nope")) {
            Err(Error::Io { path: p, .. }) => assert_eq!(p, Path::new("/nope")),
            other => panic!("expected Io, got {:?}", other.map(|_| ())),
        }
    }

    #[test]
    fn generations_torn_last_entry_is_overwritten() {
        let storage = MemStorage::default();
        three(&storage);
        let file = storage.file(path());
        let good = file.bytes();
        for torn in [
            {
                let mut b = good.clone();
                b[32 + 2 * 32 + 3] ^= 0x10;
                b
            },
            good[..32 + 2 * 32 + 20].to_vec(), // a partial last entry
        ] {
            file.set_bytes(torn);
            let mut g = Generations::load(&storage, path()).unwrap();
            assert!(g.torn_tail);
            assert_eq!(g.entries, vec![entry(1, 1), entry(2, 101)]);
            g.append(&storage, path(), entry(4, 150)).unwrap();
            assert!(!g.torn_tail);
            assert_eq!(file.bytes().len(), 32 + 3 * 32, "written over the torn entry");
            let loaded = Generations::load(&storage, path()).unwrap();
            assert_eq!(loaded.entries, vec![entry(1, 1), entry(2, 101), entry(4, 150)]);
            assert!(!loaded.torn_tail);
        }
    }

    #[test]
    fn generations_damaged_middle_is_corrupt() {
        let storage = MemStorage::default();
        three(&storage);
        let file = storage.file(path());
        let good = file.bytes();
        // Middle entry, first entry, and the header.
        for at in [32 + 32 + 5, 32 + 1, 3, 13, 20] {
            let mut b = good.clone();
            b[at] ^= 0x01;
            file.set_bytes(b);
            match Generations::load(&storage, path()) {
                Err(Error::Corrupt(d)) => assert_eq!(d.path, path()),
                other => panic!("byte {at}: expected Corrupt, got {:?}", other.map(|_| ())),
            }
        }
        // A short header.
        file.set_bytes(good[..20].to_vec());
        assert!(matches!(Generations::load(&storage, path()), Err(Error::Corrupt(_))));
        // A future version with a valid CRC.
        let mut b = good.clone();
        b[8..10].copy_from_slice(&2u16.to_le_bytes());
        let crc = crate::format::crc::salted(SALT, &[&b[0..12], &b[16..32]]);
        b[12..16].copy_from_slice(&crc.to_le_bytes());
        file.set_bytes(b);
        assert!(matches!(Generations::load(&storage, path()), Err(Error::UnsupportedFormat { .. })));
    }

    #[test]
    fn classify_cases() {
        let pos = |g, s| Position::new(Generation::new(g), s);
        // Generation 2 lost seqs 101.. (gen 3 starts at 101); generation 3 never issued anything (gen 4 starts at
        // 101 too); generation 4 is current with next seq 120.
        let g = Generations {
            salt: SALT,
            entries: vec![entry(1, 1), entry(2, 50), entry(3, 101), entry(4, 101)],
            torn_tail: false,
        };
        // Survived.
        assert_eq!(g.classify(pos(1, 1), 120), PosClass::Survived);
        assert_eq!(g.classify(pos(1, 49), 120), PosClass::Survived);
        assert_eq!(g.classify(pos(2, 100), 120), PosClass::Survived);
        assert_eq!(g.classify(pos(4, 119), 120), PosClass::Survived);
        // Lost with ended_at.
        assert_eq!(g.classify(pos(1, 50), 120), PosClass::Lost { ended_at: Some(pos(1, 49)) });
        assert_eq!(g.classify(pos(2, 103), 120), PosClass::Lost { ended_at: Some(pos(2, 100)) });
        // Lost with nothing issued that survived.
        assert_eq!(g.classify(pos(3, 101), 120), PosClass::Lost { ended_at: None });
        assert_eq!(g.classify(pos(3, 500), 120), PosClass::Lost { ended_at: None });
        // Unknown generation.
        assert_eq!(g.classify(pos(5, 101), 120), PosClass::Unknown);
        assert_eq!(g.classify(pos(0, 1), 120), PosClass::Unknown);
        // Below the generation's first seq.
        assert_eq!(g.classify(pos(2, 49), 120), PosClass::Unknown);
        // Unknown future seq in the current generation.
        assert_eq!(g.classify(pos(4, 120), 120), PosClass::Unknown);
        assert_eq!(g.classify(pos(4, u64::MAX), 120), PosClass::Unknown);
    }

    #[test]
    fn at_or_after_unknown_generation_between() {
        // A healthy journal has no hole in its table; the mapping still goes to the next generation that exists.
        let g = Generations { salt: SALT, entries: vec![entry(1, 1), entry(3, 50)], torn_tail: false };
        assert_eq!(g.at_or_after_target(Position::from_parts(2, 7)), Some(50));
        assert_eq!(g.at_or_after_target(Position::from_parts(2, u64::MAX)), Some(50));
        assert_eq!(g.at_or_after_target(Position::from_parts(2, 0)), Some(50));
    }

    #[test]
    fn at_or_after_target_cases() {
        let pos = |g, s| Position::from_parts(g, s);
        // As in `classify_cases`: generation 2 lost seqs 101.., generation 3 kept nothing, generation 4 is current.
        let g = Generations {
            salt: SALT,
            entries: vec![entry(1, 1), entry(2, 50), entry(3, 101), entry(4, 101)],
            torn_tail: false,
        };
        // Survived: the seq itself.
        assert_eq!(g.at_or_after_target(pos(1, 1)), Some(1));
        assert_eq!(g.at_or_after_target(pos(1, 49)), Some(49));
        assert_eq!(g.at_or_after_target(pos(2, 100)), Some(100));
        // Below the generation's first seq: its first seq.
        assert_eq!(g.at_or_after_target(pos(1, 0)), Some(1));
        assert_eq!(g.at_or_after_target(pos(2, 5)), Some(50));
        assert_eq!(g.at_or_after_target(pos(4, 0)), Some(101));
        // A lost tail: the next generation's first seq.
        assert_eq!(g.at_or_after_target(pos(1, 50)), Some(50));
        assert_eq!(g.at_or_after_target(pos(2, 103)), Some(101));
        assert_eq!(g.at_or_after_target(pos(3, 101)), Some(101));
        assert_eq!(g.at_or_after_target(pos(3, u64::MAX)), Some(101));
        // The current generation: the seq, also beyond the end (the visible end applies later).
        assert_eq!(g.at_or_after_target(pos(4, 101)), Some(101));
        assert_eq!(g.at_or_after_target(pos(4, u64::MAX)), Some(u64::MAX));
        // Below every generation: the first one.
        assert_eq!(g.at_or_after_target(pos(0, 0)), Some(1));
        assert_eq!(g.at_or_after_target(pos(0, u64::MAX)), Some(1));
        // Above every generation: none.
        assert_eq!(g.at_or_after_target(pos(5, 0)), None);
        assert_eq!(g.at_or_after_target(pos(u64::MAX, u64::MAX)), None);
        // An empty table.
        let empty = Generations { salt: SALT, entries: vec![], torn_tail: false };
        assert_eq!(empty.at_or_after_target(pos(0, 0)), None);
    }
}
