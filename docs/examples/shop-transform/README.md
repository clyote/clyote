# Extract and transform in one Pipeline

Reads the orders of an example shop into a local directory, then writes the tables `orders_clean` and `orders_by_day`
from them with one SQL file each. The address in the manifest, `https://api.example.com/v1/`, is an example: put the
address of your own API in `base_url` before you run it.

```sh
clyote validate pipeline orders
clyote run orders
clyote status orders
```

`validate` works as the folder is. The rows land under `pipelines/orders/data/`: a relative `path` is read from the Pipeline file's directory. See [`clyote run` runs the stages](../../operations/transform.md#clyote-run-runs-the-stages).
