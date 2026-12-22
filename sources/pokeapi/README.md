# pokeapi source

Reads the public PokeAPI list of Pokémon, with no authentication. It is a bundled manifest of the `api` type, and the one the quickstart loads.

Evidence: Tested, as the `api` type. The quickstart reads the public PokeAPI, and no other third-party API is run by this repository's tests.

Reference: [docs/reference/sources/api.md](../../docs/reference/sources/api.md)

## Versions

Each version is immutable at `<version>/manifest.yaml` and listed in [`../index.json`](../index.json). `clyote create manifest pokeapi[@<version>] --from-registry` downloads one.

| Version | Needs Clyote | Date | What changed |
|---|---|---|---|
| 0.1.0 | 0.2.0 | 2026-12-18 | The first published version: the `pokemon` stream, paginated by `offset`. |
| 0.1.1 | 0.2.0 | 2026-12-22 | The same stream and data, written with one key or item on each line. |
