# Vector search tuning

How an embedding feature group's k-NN index is built and searched, and which knobs move recall, latency and memory.
The defaults are OpenSearch's: an HNSW graph on faiss with `m` 16, searched with `ef_search` 100.
Change them only for a measured problem: low recall, slow searches, or an index that does not fit in memory.

## At creation (fixed for the life of the feature group)

```python
from hsfs.embedding import EmbeddingIndex, SimilarityFunctionType

embedding_index = EmbeddingIndex(index_name="products", num_shards=3)
embedding_index.add_embedding(
    name="product_vector",
    dimension=1024,
    similarity_function_type=SimilarityFunctionType.COSINE,
    m=32,                 # graph degree: higher recall, more memory, slower build
    ef_construction=256,  # graph build quality: slower ingestion
    ef_search=200,        # default candidates per search (faiss only)
    mode="on_disk",       # compressed in memory, rescored from disk
)
```

| Option | Use it when | Cost |
|---|---|---|
| `m` (at least 2) | Recall is low, especially for embeddings above ~512 dimensions | Memory grows with `m`; slower build |
| `ef_construction` | Recall is low even with a high `ef_search` | Slower ingestion |
| `ef_search` | Most searches need more recall than the default | Slower searches; `lucene` takes it only per search |
| `engine="lucene"` | Small index, or searches whose filter leaves few rows | Fewer compression levels |
| `compression_level="2x"` | Halve memory with almost no recall loss (fp16 on faiss) | Small recall loss |
| `mode="on_disk"` | Index does not fit in memory | Slower searches; rescoring reads disk |
| `num_shards`, `num_replicas` | Index of its own (needs `index_name`) holding tens of millions of vectors | More OpenSearch resources |

Compression levels by engine on OpenSearch 3.8: faiss takes `1x`, `2x`, `8x`, `16x`, `32x`; lucene takes `1x`, `4x`, `32x`, and not `1x` with `on_disk`.
OpenSearch refuses other combinations when the feature group is created, and the feature group is not created.
Shards and replicas cannot be set on the project's shared default index, which is used when `index_name` is not given.

## Per search

```python
fg.find_neighbors(vector, k=10, ef_search=400)              # more recall for this search
fg.find_neighbors(vector, k=100, max_distance=0.3)          # all within a distance, at most 100
fg.find_neighbors(vector, k=100, min_score=0.8)             # all above a score, at most 100
fg.find_neighbors(vector, k=10, oversample_factor=3.0)      # compressed index: rescore 3x k candidates
fg.find_neighbors(vector, k=10, exact=True, filter=fg.category == "shoes")  # true nearest of the filtered rows
```

- `max_distance` is in OpenSearch's distance: squared L2 for `L2`, `1 - cosine` for `COSINE`, the negated dot product for `DOT_PRODUCT`.
  For `L2` it is the same number `find_neighbors` returns as the score.
- `exact=True` scores every row that passes the filter, so it gives the true nearest neighbors.
  Use it to measure the recall of the approximate search, or when the filter leaves only a few thousand rows.
  It cannot be combined with `ef_search`, `rescore` or `oversample_factor`.
- `rescore=False` skips rescoring an `on_disk` index, trading recall for latency.

## Measuring recall

Compare the approximate result with the exact one on a sample of query vectors:

```python
def recall(fg, vectors, k=10, **search):
    hits = 0
    for v in vectors:
        truth = {repr(r[1]) for r in fg.find_neighbors(v, k=k, exact=True)}
        found = {repr(r[1]) for r in fg.find_neighbors(v, k=k, **search)}
        hits += len(truth & found)
    return hits / (k * len(vectors))

recall(fg, sample, ef_search=100), recall(fg, sample, ef_search=400)
```

Raise `ef_search` first; if recall stays low, recreate the feature group with a higher `m` or `ef_construction`.

## Version requirements

`max_distance` and `min_score` need OpenSearch 2.14 or later, per-search `ef_search` 2.16, and `rescore`, `oversample_factor` and `on_disk` 2.17.
Hopsworks 5.1 ships OpenSearch 2.19 and 5.2 ships 3.8; a 5.0 cluster's OpenSearch 1.3 takes none of them, and the search fails with a message naming the refused option.
