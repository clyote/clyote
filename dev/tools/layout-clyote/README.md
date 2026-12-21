# The directory layout of 0.3.0

`layout.py` moves the workspace directories and rewrites the paths that name them, as one commit that is
exactly its output. Run it on a clean work tree:

```sh
python3 dev/tools/layout-clyote/layout.py
```

It moves `clyote/`, `transform/`, `enrich/` and `common/` into `cli/` (one directory per command), `engine/`
(the transform and enrich libraries) and `core/` (the core and the shared crates). Package names do not
change. `MOVES` in the script is the whole list; its header says what is rewritten and what stays frozen.

To check the commit, run the script on its parent and compare `git write-tree` with the commit's tree. The
changes a script cannot derive (lists of top-level directories in tests and tools, prose) are the commits
after it.
