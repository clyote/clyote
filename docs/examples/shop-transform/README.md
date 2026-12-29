# Extract and transform in one Pipeline

Reads the orders of an example shop into a local directory, then writes the tables `orders_clean` and `orders_by_day`
from them with one SQL file each. The address in the manifest, `https://api.example.com/v1/`, is an example: put the
address of your own API in `base_url` before you run it.

```sh
clyote validate pipeline orders
clyote run pipeline orders
clyote status pipeline orders
```

`validate` works as the folder is. A run writes the rows of each table as files under `data/`, and keeps its own store under `control/`, both in this folder ([where the files are](../../reference/destinations/local.md#where-the-files-are)). See [`clyote run pipeline` runs the stages](../../operations/transform.md#clyote-run-pipeline-runs-the-stages).
