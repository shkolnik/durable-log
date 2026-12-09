# v1 fixtures (format revision 1)

Journals written by the v1 build, read by `tests/format_rev2.rs` to show that this build opens and reads them
(R17).

## How they were made

1. A worktree at the v1 merge commit `e1162a0`.
2. `generate.rs` (this folder) copied into that worktree's `crates/durable-log/examples/`.
3. Run there: `cargo run -p durable-log --example generate --features fault-injection -- <output dir>`.
4. The output files copied here. The copy in the v1 worktree was then removed.

Each fixture is a journal at `/j` on simulated storage. The output is deterministic: two runs gave the same bytes.

## Files

- `<name>.dlogfix`: the simulated storage's page cache after the run (what a reopen after a process kill sees).
  Entries, little-endian, sorted by name:
  `name_len u16 | name | file_len u64 | extent_count u32 | (offset u64, len u32, bytes)*`.
  Names are absolute paths. A name ending in `/` is a directory, with length 0 and no extents. Every byte of a
  file outside its extents is zero. `durable_log::testing::load_fixture` loads one, synced, so disk and cache agree.
- `<name>.records`: one line per record, `index len class status position`, after a `tag N` line; `#` starts a
  comment. The record bytes are a function of the tag, index and length (see `record` in `generate.rs`). Status is
  `visible` (must read back), `hidden` (reaped, must not read back) or `maybe` (in flight at a kill).

## Fixtures

- `clean`: three runs, with rollovers, barriers and a clean close each.
- `crashed`: a barrier, more records, then a process kill during an append. One record is `maybe`.
- `reap`: reapable records with a 1 h ttl; the first batch expired and was reaped, the second is live.
- `full-segment`: records fill segment 1 to exactly the v1 reserve (136 bytes before the end); no spare could be
  made, so the close mark sits in the reserve.
- `torn-generation-start`: a clean close, then a reopen killed while it wrote its `GenerationStart`.
- `reaped-after-mark`: a `Reaped` frame written after the close mark.
