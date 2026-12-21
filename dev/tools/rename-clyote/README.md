# rename-clyote

The scripted rename of the product from its first name to Clyote, kept so that it can be run again and its result compared. It
compiles and runs nothing of the product: it moves and rewrites files, and calls `cargo fmt --all`.

```sh
git switch --detach <the commit that adds this folder>     # a clean work tree
dev/tools/rename-clyote/rename.sh                          # leaves the result staged
git write-tree                                             # compare with the tree of the committed result
```

A second worker reproduces the result like this: check out the commit that added this folder (the parent of the
mechanical commit), run `rename.sh`, run `git write-tree`, and compare with `git rev-parse <mechanical commit>^{tree}`. The two
trees are equal when the script is deterministic (it is: no clock, no network, no random order; `cargo fmt` is pinned by
`rust-toolchain.toml`).

## What it does, in order

1. Moves every tracked path that carries the old name (`git mv`): `runnel/` becomes `clyote/`, `runnel-*` becomes `clyote-*`, and so on.
2. Rewrites the content of every tracked text file with the ordered rules of `rename.py` (`RULES`): repository URLs and the pinned image
   name first (`ghcr.io/clyote/clyote`, `github.com/clyote/clyote-cli`), then `RNL-` to `CLY-`, `RNL_` to `CLY_`, then the product word in
   its three cases. Every spelling is length-preserving, so column widths, help wraps, TSV layouts and identifier limits stay valid.
3. Rewrites the two `Cargo.lock` files: package names, and the order of packages and of each `dependencies` list, the way cargo sorts them.
4. Sorts the rows of the diagnostic registries (`*/registry/*.tsv`) by code, and the rows of each family of `docs/reference/diagnostics.md`.
5. Rewrites the digests of tracked files: a 64-hex token that was the SHA-256 of a tracked file before the run becomes the SHA-256 of that
   file now (`sources/image-manifest-allowlist.sha256`, `sources/index.json`, fixtures that pin a manifest digest).
6. Runs `cargo fmt --all`, then scans every tracked path and text file outside `PROTECT.txt` and exits 1 with the places when the old
   name is left over. It also reports how many relative markdown links (and anchors) are broken before and after.

`PROTECT.txt` lists what stays as written (the changelog history, the dated records, the upgrade history, the released schema
snapshots) with a reason for each entry. `--check` is reserved; `--no-fmt` skips `cargo fmt`; `--allow-dirty` runs on a dirty tree.

## What it does not do

Hashes of documents, hash seeds, golden digests and every other value that is computed from text containing a renamed token are not
recomputed here: a test that pins one fails on the first hosted run and prints the actual value. The script also does not touch the
code that needs a decision (the legacy-store guard, the schema snapshot name map, the image and identity split of `resolve-image.sh`).
Those are separate commits after the mechanical one.

The script and this folder name the old spelling on purpose and are the one place outside `PROTECT.txt` that does.

## What the script does not do

The script is a substitution, so it cannot know three kinds of thing; each was fixed by hand in a
commit after the script's own (the commit message of the fix says which):

- **Data that stayed as it was written.** The encrypted JWT fixtures were encrypted with a passphrase
  that spelled the old name; the tests now spell it in two pieces. A dated record that quotes a
  manifest under the old `api_version` is skipped by the manifest corpus test.
- **Truncations of the old name.** A test that cut a statement at a fixed width kept the first
  letters of the old name (`_run`), which no substitution of the whole word reaches.
- **Digests of the renamed text.** A digest of bytes that contain a renamed token moves with it.
  Where the preimage is a short seed (run ids, ownership labels, table names, event ids) the new
  value was computed with the formula the code uses and checked first against the old pin, which it
  has to reproduce exactly; the rest were taken from the values the hosted gate printed.
