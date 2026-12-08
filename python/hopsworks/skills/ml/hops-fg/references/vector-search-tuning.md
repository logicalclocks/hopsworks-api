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
| --- | --- | --- |
| `m` (at least 2) | Recall is low, especially for embeddings above ~512 dimensions | Memory grows with `m`; slower build and searches |
| `ef_construction` | Recall is low even with a high `ef_search` | Slower ingestion |
| `ef_search` | Most searches need more recall than the default | Slower searches; `lucene` takes it only per search |
| `engine="lucene"` | Small index, or searches whose filter leaves few rows | Fewer compression levels |
| `compression_level="2x"` | The vectors take most of the index's memory (fp16 on faiss) | Halves the vectors, not the graph's links; no recall loss measured |
| `mode="on_disk"` | Index does not fit in memory | Recall about 1 point lower at the default `ef_search`; raise it per search |
| `data_type="byte"` | Embeddings already quantized to int8 | Integer arrays (-128..127); no `mode`/`compression_level`; cosine needs `engine="lucene"` |
| `data_type="binary"` | Binary codes compared by Hamming distance | `similarity_function_type=HAMMING`; `dimension` in bits, a multiple of 8; arrays of `dimension / 8` integers |
| `num_shards`, `num_replicas` | Index of its own (needs `index_name`) holding tens of millions of vectors | More OpenSearch resources |

Measured on OpenSearch 3.8 with 250k 768-d and 150k 1536-d cosine embeddings, 2g heap, recall@10 against exact search:

| Index | Recall@10 | p50 latency | Memory |
| --- | --- | --- | --- |
| Defaults | 0.995 to 0.999 | 4.5 to 7 ms | 4.1 to 4.4 GB peak |
| `m=32, ef_construction=256` | 0.999 to 1.000 | 30 to 50% slower | Same; up to 40% slower ingestion |
| `compression_level="2x"` | Same as defaults | Same | k-NN memory 769 → 402 MB at 768-d (links unchanged, so less saving at low dimension or high `m`); peak 0.5 GB lower |
| `mode="on_disk"` | 0.979 to 0.992; 0.989 to 0.997 with `ef_search=200` | Fastest, 2.7 to 3.3 ms | Peak about 1.3 GB lower |
| `engine="lucene"` | 0.983 to 0.996 | 3 to 4 ms | Peak 1.0 to 1.5 GB lower |

At a 4000Mi memory limit, OpenSearch was OOM-killed in one of three runs with the defaults and in every run with `m=32`; `on_disk`, `lucene` and `2x` fit.
`ef_search=64` per search cut latency by a quarter for under 1 point of recall.

Compression levels by engine on OpenSearch 3.8: faiss takes `1x`, `2x`, `8x`, `16x`, `32x`; lucene takes `1x`, `4x`, `32x`, and not `1x` with `on_disk`.
OpenSearch refuses other combinations when the feature group is created, and the feature group is not created.
Shards and replicas cannot be set on the project's shared default index, which is used when `index_name` is not given.
The index options need Hopsworks 5.3; against an older backend, creating the feature group raises rather than building an index with the defaults.

Binary vectors pack 8 bits into each integer from -128 to 127: a 256-bit code is an `array<int>` of 32 values, and `find_neighbors` returns the number of differing bits as the score.
OpenSearch runs no `max_distance`/`min_score` search on binary vectors except with `exact=True`, and OpenSearch 2.19 fails a radial search of byte vectors (fixed in 3.x).

## Per search

```python
fg.find_neighbors(vector, k=10, ef_search=400)              # more recall for this search
fg.find_neighbors(vector, k=10, oversample_factor=3.0)      # on_disk index above: rescore 3x k candidates
fg.find_neighbors(vector, k=10, exact=True, filter=fg.category == "shoes")  # true nearest of the filtered rows

# Every row within a distance or above a score, at most k of them:
# exact on any index, which is the only one guaranteed to find every such row.
fg.find_neighbors(vector, k=100, exact=True, max_distance=0.3)
fg.find_neighbors(vector, k=100, exact=True, min_score=0.8)
# Approximate on an index that is not quantized beyond 2x (no on_disk, compression 1x or 2x):
# faster, and it can miss rows within the bound that the graph walk does not reach.
plain_fg.find_neighbors(vector, k=100, max_distance=0.3)
```

- `max_distance` is in OpenSearch's distance: squared L2 for `L2`, `1 - cosine` for `COSINE`, the negated dot product for `DOT_PRODUCT`.
  For `L2` it is the same number `find_neighbors` returns as the score.
- `exact=True` scores every row that passes the filter, so it gives the true nearest neighbors.
  Use it to measure the recall of the approximate search, or when the filter leaves only a few thousand rows.
  It cannot be combined with `ef_search`, `rescore` or `oversample_factor`.
- `rescore=False` skips rescoring an `on_disk` index; recall fell to about 0.7, so keep rescoring on.
- `rescore` and `oversample_factor` apply to the `k` nearest and cannot be combined with `max_distance` or `min_score`.
- OpenSearch runs no approximate `max_distance`/`min_score` search on a quantized index (`on_disk`, which compresses 32x by default, or `compression_level` above `2x`) or on binary vectors; the SDK refuses it and points to `exact=True`.
- `exact=True` needs every shard of the index: when one is unavailable, it raises instead of answering from the rest.
- The returned score is `1 / OpenSearch score - 1`, smaller is nearer; a row opposite to the query under `COSINE` gets `math.inf`.

## Measuring recall

Compare the approximate result with the exact one on a sample of query vectors, over the same rows:

```python
def recall(fg, vectors, primary_key, k=10, filter=None, **search):
    """Mean share of the true nearest neighbors the approximate search finds; None when no query has any."""
    key = [f.name for f in fg.features].index(primary_key)
    shares = []
    for v in vectors:
        truth = {r[1][key] for r in fg.find_neighbors(v, k=k, filter=filter, exact=True)}
        if not truth:
            continue  # no row passes the filter: nothing to find, so the query says nothing about recall
        found = {r[1][key] for r in fg.find_neighbors(v, k=k, filter=filter, **search)}
        shares.append(len(truth & found) / len(truth))
    return sum(shares) / len(shares) if shares else None

recall(fg, sample, "product_id", ef_search=100), recall(fg, sample, "product_id", ef_search=400)
```

Pass the same `filter` to both searches, and compare by primary key: a feature group with fewer than `k` matching rows gives fewer than `k` true neighbors, and finding all of them is a recall of 1.

Raise `ef_search` first; if recall stays low, recreate the feature group with a higher `m` or `ef_construction`.

## Version requirements

`max_distance` and `min_score` need OpenSearch 2.14 or later, per-search `ef_search` 2.16, and `rescore`, `oversample_factor` and `on_disk` 2.17.
Hopsworks 5.1 ships OpenSearch 2.19 and 5.2 ships 3.8; a 5.0 cluster's OpenSearch 1.3 takes none of them, and the search fails with a message naming the refused option.
