# Extract and transform in one Pipeline

Reads the public [PokeAPI](https://pokeapi.co) list of Pokémon into a local directory, then writes the table `species`
from it with one SQL file. It needs no account.

```sh
clyote validate --pipeline pipelines/pokeapi/pipeline.yaml
clyote run --pipeline pipelines/pokeapi/pipeline.yaml
clyote status --pipeline pipelines/pokeapi/pipeline.yaml
```

The rows land under `pipelines/pokeapi/data/`: a relative `path` is read from the Pipeline file's directory. See [`clyote run` runs the stages](../../operations/transform.md#clyote-run-runs-the-stages).
