//! The class of the filesystem holding a journal, and the refusal of network filesystems (spec 8.1, 13; R12).

use std::path::Path;

use crate::error::{Error, Result};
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
pub(crate) fn classify(fs_type: &str) -> FsClass {
    match fs_type {
        "ext4" | "xfs" | "overlay" => FsClass::Qualified,
        "btrfs" | "zfs" | "bcachefs" => FsClass::CopyOnWrite,
        "tmpfs" | "ramfs" => FsClass::MemoryOnly,
        "nfs" | "nfs4" | "cifs" | "smb3" | "smbfs" | "9p" | "virtiofs" | "ceph" | "afs" | "ncpfs" | "lustre"
        | "gfs2" | "ocfs2" | "glusterfs" | "fuse" => FsClass::Network,
        // A FUSE daemon may serve anything, often a remote store. `fuseblk` (a local block device) is not here.
        t if t.starts_with("fuse.") => FsClass::Network,
        _ => FsClass::Unknown,
    }
}

/// The type and class of the filesystem that holds (or will hold) `dir`. `UnsupportedFilesystem` for a network
/// filesystem unless `allow_network`. Called by `open` before it creates anything.
pub(crate) fn check(storage: &dyn Storage, dir: &Path, allow_network: bool) -> Result<(Option<String>, FsClass)> {
    let fs_type = storage.fs_type(dir);
    // No type (no readable mountinfo) opens as an unknown one.
    let class = fs_type.as_deref().map_or(FsClass::Unknown, classify);
    if let (FsClass::Network, false, Some(t)) = (class, allow_network, &fs_type) {
        return Err(Error::UnsupportedFilesystem { path: dir.to_path_buf(), fs_type: t.clone() });
    }
    Ok((fs_type, class))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filesystem_class_table() {
        let table: &[(&str, FsClass)] = &[
            ("ext4", FsClass::Qualified),
            ("xfs", FsClass::Qualified),
            ("overlay", FsClass::Qualified),
            ("btrfs", FsClass::CopyOnWrite),
            ("zfs", FsClass::CopyOnWrite),
            ("bcachefs", FsClass::CopyOnWrite),
            ("tmpfs", FsClass::MemoryOnly),
            ("ramfs", FsClass::MemoryOnly),
            ("nfs", FsClass::Network),
            ("nfs4", FsClass::Network),
            ("cifs", FsClass::Network),
            ("smb3", FsClass::Network),
            ("smbfs", FsClass::Network),
            ("9p", FsClass::Network),
            ("virtiofs", FsClass::Network),
            ("ceph", FsClass::Network),
            ("afs", FsClass::Network),
            ("ncpfs", FsClass::Network),
            ("lustre", FsClass::Network),
            ("gfs2", FsClass::Network),
            ("ocfs2", FsClass::Network),
            ("glusterfs", FsClass::Network),
            ("fuse", FsClass::Network),
            ("fuse.sshfs", FsClass::Network),
            ("fuse.glusterfs", FsClass::Network),
            ("fuseblk", FsClass::Unknown),
            ("fusectl", FsClass::Unknown),
            ("ext3", FsClass::Unknown),
            ("sim", FsClass::Unknown),
            ("EXT4", FsClass::Unknown),
            ("", FsClass::Unknown),
        ];
        for (name, class) in table {
            assert_eq!(classify(name), *class, "{name:?}");
        }
    }
}
