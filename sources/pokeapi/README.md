# pokeapi source

Reads the public PokeAPI list of Pokémon, with no authentication. It is a bundled manifest of the `api` type.

Evidence: Tested, as the `api` type. The tests that read the public PokeAPI are ignored unless asked for.

Reference: [docs/reference/sources/api.md](../../docs/reference/sources/api.md)

## Versions

Each version is immutable at `<version>/manifest.yaml` and listed in [`../index.json`](../index.json). `clyote create manifest pokeapi[@<version>] --from-registry` downloads one.

| Version | Needs Clyote | Date | What changed |
|---|---|---|---|
| 0.1.0 | 0.1.0 | 2026-12-25 | The first published version: the `pokemon` stream, paginated by `offset`. |
