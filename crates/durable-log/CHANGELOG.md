# Changelog

## 0.2.0

### Upgrade note

There is no way back. Once a 0.2 build has opened a journal, a 0.1 build refuses it with `UnsupportedFormat` and
leaves its files untouched. 0.2 reads every journal 0.1 wrote. Keep a copy of the journal directory, taken while it
is closed, if you may need to go back to 0.1.

### Breaking in 0.2

Look at each of these when you upgrade. `Error`, `Info` and `Options` were already `#[non_exhaustive]` in 0.1, so their
new variants and fields break nothing. `TrimReport` and `Prefill` are `#[non_exhaustive]` from the start.

- `Start` gains `AtOrAfter`. `Start` was not `#[non_exhaustive]` in 0.1, so an exhaustive `match` on it stops
  compiling. It is `#[non_exhaustive]` now, so this is the last time.
- `Error::ObserverPanicked` changes from a unit variant to `ObserverPanicked { position }`. Code that builds or
  matches the unit form stops compiling.
- An observer panic now consumes its position. A `Withdrawn` frame takes it, reads skip it as a gap, and a barrier on
  it returns once that frame is durable. 0.1 gave the same seq to the next record.
- `Info::generation` and `Info::syncs` keep their names and change meaning. `generation` is the current generation:
  after a clean open, the generation of the run that closed. `syncs` counts only passes that synced a file; 0.1
  counted every completed pass.
- The generation no longer changes at every open. It changes when a journal is created and at every open after an
  unclean stop. A consumer that read a generation change as "the process restarted" must read it as "there was an
  unclean stop, and a tail may have been lost".
- A read on a position below the trim floor returns `Error::Trimmed { first_kept }`, where 0.1 had an
  `UnknownPosition` branch it could not reach. A barrier on such a position returns `Ok`.
- `open` refuses network and host-shared filesystems (NFS, SMB, 9p, virtiofs, FUSE and others) with
  `Error::UnsupportedFilesystem`, unless `Options::allow_network_fs` is set. An open that worked on such a mount with
  0.1 now fails.
- On disk: a journal that 0.2 has opened cannot be opened by a 0.1 build (format revision 2). A new journal starts in
  a 1 MiB segment, and each segment keeps 192 bytes in reserve, where 0.1 kept 136.

### Added

- `Start::AtOrAfter(position)`: the first record at or after a position, across a lost tail, a later generation, a
  gap or a trimmed range. The cursor for "continue from here".
- `Position::from_parts` and `Position::parts`. The 17-byte `encode` form and the `g8.103` text form are stated as
  stable formats.
- `Journal::visible()` and `Journal::visible_after(seen)`: the last visible position without I/O, and a wait for it to
  move.
- Clean opens. `close` writes a close mark. The next open then keeps the generation and the spares, and writes one
  small range with one `fdatasync` instead of zeroing up to a segment.
- `Options::prefill` (`Background`, `OnOpen`, `Explicit`) and `Journal::prepare()`: the consumer chooses when the
  zero-fill of spare segments is paid. `Info::main_spares_ready` and `Info::reap_spare_ready` report the spares.
- Retention: `Journal::trim_before(position)` and `Journal::trim_older_than(age)` drop whole old main segments behind
  a durable `Trimmed` marker. `TrimReport`, `Info::first_kept` and `Error::Trimmed`.
- `Options::clock_checkpoint_interval`: how often an idle journal with unreaped records writes its clock reading.
  Default: `reap_interval`, as in 0.1.
- `Options::allow_network_fs`, `Info::fs_class` and `FsClass`.
- `Info::opened_clean`, and sync timing and exposure: `sync_time_total`, `sync_time_max`, `certifies`,
  `exposure_total` and `exposure_max`.
- `Error::is_closed()`, `is_failed()` and `is_no_space()`.
- The inspector reports whether the journal stopped cleanly and why not, the header version of each segment, the
  marks, `Withdrawn` and `Trimmed` frames, and the trim floor.

### Changed

- The tokio requirement is `1.28`, the lowest release with which the crate builds and passes its tests (0.1 asked for
  `1.54`). It is a lower bound; your lock file picks the version. CI checks the floor.
- An empty journal takes 33 MiB at the defaults (34 MiB with a TTL), where 0.1 took 64 MiB (65 MiB).

### Fixed

- Creating a journal could make `generations` durable before the `main/` and `reap/` directories. After a power loss
  at that moment, every later open failed. 0.1 has the same order. 0.2 syncs the journal directory after making both
  directories and before the rename. A journal whose create was cut this way by a 0.1 build is not repaired; see
  `docs/results/phase2-durable-log.md`, section 8.

## 0.1.0

The first release: visible-before-durable appends, a background sync with a per-record durable barrier, reapable
records, followers, crash recovery that fails loud, and the read-only inspector.
