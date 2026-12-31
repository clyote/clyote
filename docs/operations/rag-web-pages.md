# Prepare web pages for search (RAG)

Retrieval-augmented generation (RAG) searches short pieces of your documents and hands the best ones
to a model. This page reads web pages and writes a table with one row per piece, or chunk: the page,
the position of the chunk in it and its text in Markdown. It is experimental: the names and the
output of what it uses may still change.

Three things do it:

- [`decoder: text`](../reference/clyote-manifest.md#the-text-decoder) reads a page whole, as one
  record with the column `text`.
- [`html_to_markdown(text)`](#the-two-sql-functions) turns its HTML into Markdown.
- [`chunk_text(text, size, overlap)`](#the-two-sql-functions) cuts the Markdown into chunks.

## The project

```text
manifests/docs-site/manifest.yaml
pipelines/docs-pages/pipeline.yaml
pipelines/docs-pages/sql/page_chunks.sql
```

The source reads a list of pages of one site. The address is an example: put yours in `base_url`,
and the paths of your pages in the pipeline.

```yaml
# manifests/docs-site/manifest.yaml
api_version: clyote/v1
kind: manifest
id: docs-site
version: 0.1.0
config_schema:
  type: object
  additionalProperties: false
  properties:
    pages:
      description: Paths of the pages to read.
      type: array
      items:
        type: string
  required:
    - pages
base_url: https://docs.example.com/
auth:
  type: none
streams:
  - name: pages
    path: "{{ stream_partition.page }}"
    method: GET
    decoder: text
    primary_key:
      - page
    partitions:
      values: "{{ config.pages }}"
      param: page
      inject_into: path
      concurrency: 4
    transformations:
      add_fields:
        page:
          value: "{{ stream_partition.page }}"
          value_type: string
    schema:
      type: object
      properties:
        page:
          type: string
        text:
          type: string
      required:
        - page
        - text
```

The pipeline loads the pages into a directory of this machine, then a
[transform stage](transform.md) builds the chunks from what was loaded.

```yaml
# pipelines/docs-pages/pipeline.yaml
api_version: clyote/v1
kind: pipeline
id: docs-pages

extract:
  source:
    manifest: docs-site
    config:
      pages:
        - install
        - quickstart
        - pricing
  destination:
    manifest: local
    config:
      format: parquet
  streams:
    - name: pages
      sync_mode: full_refresh
  output:
    write_mode: overwrite

transform:
  docs-chunks:
    inputs:
      - stream: pages
    outputs:
      page_chunks:
        sql: sql/page_chunks.sql
        primary_key:
          - page
          - chunk_index
        schema:
          type: object
          required:
            - page
            - chunk_index
            - text
          properties:
            page:
              type: string
            chunk_index:
              type: integer
            text:
              type: string
    output:
      write_mode: overwrite
```

```sql
-- pipelines/docs-pages/sql/page_chunks.sql
WITH converted AS (
  SELECT page, html_to_markdown(text) AS markdown
  FROM pages
),
titled AS (
  SELECT page, substr(markdown, strpos(concat(E'\n', markdown), E'\n# ')) AS markdown
  FROM converted
),
chunks AS (
  SELECT page, unnest(chunk_text(markdown, 1200, 150)) AS chunk
  FROM titled
)
SELECT page,
       json_get_int(chunk, 'index') AS chunk_index,
       json_get_str(chunk, 'text') AS text
FROM chunks
WHERE chunk IS NOT NULL
```

`titled` starts the text of each page at its title, its first `# ` heading. What stands above it is
most often the menu of the site, which would fill chunks of its own. A page that has no title keeps
all its text: `strpos` then gives 0, and `substr` reads from the start. A line of a code block that
starts with `# ` counts too, so look at a sample of your pages before you keep this step.

## Run it

Check the files offline, then look at a sample before anything is written to the destination. A
sample reads one page of a stream unless `--pages` says more; here each page of the list is one:

```sh
clyote validate pipeline docs-pages
clyote run pipeline docs-pages --sample --pages 3
clyote query pipeline docs-pages --sample "SELECT page, chunk_index, text FROM transformed.page_chunks ORDER BY page, chunk_index"
```

Load the pages and build the table, then read it or export it:

```sh
clyote run pipeline docs-pages
clyote query pipeline docs-pages "SELECT page, count(*) AS chunks FROM transformed.page_chunks GROUP BY page"
clyote export pipeline docs-pages.transformed.page_chunks
```

Each run reads the pages of the list again and replaces both tables, so a page that changed, shrank
or left the list leaves no old chunk behind.

## The two SQL functions

Both are available in the SQL of a `transform` stage, in samples and in `clyote query pipeline`.

**`html_to_markdown(text)`** gives the Markdown of an HTML text.

- Headings, paragraphs, lists, links with their address, code, tables, quotes and emphasis are kept.
- These elements are dropped with all the text in them: `script`, `style`, `title`, `noscript`,
  `noembed`, `noframes`, `iframe`, `textarea`, `xmp`, `plaintext`, `template`, `canvas` and `svg`.
  Images, `input` fields and comments give nothing.
- Hidden elements are dropped too. An element is hidden when it has `hidden`, `popover`,
  `aria-hidden="true"`, a `style` with `display: none` or `visibility: hidden`, or is a `dialog`
  without `open`. A `dialog` with `open` is shown, with `popover` too. Stylesheets and class names are not read.
- A link is written when its address is relative or starts with `http:`, `https:`, `mailto:` or
  `tel:`. With any other address its text is written without a link. A relative address is not
  completed with that of the page.
- Menus, headers and footers of a site are text of the page, and are kept.
- Broken HTML does not fail. NULL gives NULL.

**Do not trust the result.** It is text of a page you do not control, and it is not escaped: what
the page writes as `&lt;script&gt;` becomes `<script>`, and text that looks like Markdown, a link
among it, is read as Markdown. Escape or sanitize it before you show it as HTML.

**`chunk_text(text, size, overlap)`** gives the chunks of a text, as a list for `unnest`. Each item
is JSON text, `{"index": 0, "text": "..."}`, read with `json_get_int` and `json_get_str`.

- `size` is the most characters of a chunk, from 1 to 100000. `overlap` is how many characters of a
  chunk the next one may repeat, from 0 to less than `size`. A wrong number written in the SQL is
  refused by `clyote validate pipeline`.
- A chunk ends at a heading, else a paragraph, a sentence, a line or a word, and never inside a
  character. A word longer than `size` is cut.
- The same text and numbers give the same chunks.
- A NULL or empty text has no chunk. Keep `WHERE chunk IS NOT NULL`, as above: it leaves out the
  empty row `unnest` can give for a NULL text.
- A column selected beside `unnest` is repeated on every chunk: select only what a chunk needs.

**Memory.** SQL that calls either function reads its tables at most 64 rows at a time, and fewer
when the texts are large. One call may make at most a quarter of the [transform
memory](transform.md) for the rows it is given; past that the run stops and says so. A column
selected beside `unnest` is not held to that: a large page repeated on each of its chunks can take
more memory than the machine has.

## Start from an address

`create source` reads one page of the address. When it is an HTML page, it says so and writes the
source with `decoder: text`:

```sh
clyote create source docs-site --url https://docs.example.com/install
```

That source reads the one page. For a list of pages, add `config_schema`, `path`, `partitions` and
`transformations` as in the manifest above.

Over the [MCP server](mcp.md), `create_source` sends nothing; `detect_schema` reads the page and
writes `decoder: text`.

## Limits

One run reads at most 100 pages and 100 requests, 8 MiB a page and 64 MiB in all, unless the
pipeline says more under `extract.limits`:

```yaml
extract:
  limits:
    max_requests: 500
    max_pages: 500
    max_response_bytes: 16777216
    max_total_bytes: 268435456
```

A page is read in the charset of its `Content-Type`. When that names none, an HTML page is read in the
charset of its `<meta>` tag, looked for in its first 1024 bytes as a browser does; else in UTF-8.

## What is not here

- **PDF and office files.** Only text the server answers with is read.
- **Pages that need JavaScript.** The page is read as the server sends it; what a browser would add
  is not there.
- **Following links.** The pages are the ones listed.
- **A page as the download of a job.** `decoder: text` reads a stream's own pages. The download of
  a [`job`](../reference/clyote-manifest.md#4-asynchronous-jobs) stream takes `json`, `jsonl`, `csv` or `xml`.
- **Embeddings and vector databases.** The result is a table of text; computing embeddings and
  loading them elsewhere is yours to do.
