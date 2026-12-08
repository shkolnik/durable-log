//! The class of the filesystem holding a journal, and the refusal of network filesystems (spec 8.1, 13; R12).

use std::path::Path;

use crate::error::Result;
use crate::storage::Storage;

/// What the crate knows about a filesystem type.
#[non_exhaustive]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FsClass {
    /// Qualified: ext4, XFS, overlay.
    Qualified,
    /// Copy-on-write: btrfs, ZFS, bcachefs. Works; prefilled segments do not keep their blocks.
    CopyOnWrite,
    /// A network or host-shared filesystem; refused unless `Options::allow_network_fs`.
    Network,
    /// Memory only (tmpfs, ramfs): nothing survives a restart of the machine.
    MemoryOnly,
    /// Any other type, or the type is not known.
    Unknown,
}

/// The class of a filesystem type name as `/proc/self/mountinfo` writes it.
#[expect(dead_code, reason = "gate 1 unit C uses it")]
pub(crate) fn classify(fs_type: &str) -> FsClass {
    let _ = fs_type;
    FsClass::Unknown
}

/// The type and class of the filesystem that holds (or will hold) `dir`. `UnsupportedFilesystem` for a network
/// filesystem unless `allow_network`. Called by `open` before it creates anything.
pub(crate) fn check(storage: &dyn Storage, dir: &Path, allow_network: bool) -> Result<(Option<String>, FsClass)> {
    let _ = allow_network;
    Ok((storage.fs_type(dir), FsClass::Unknown))
}
