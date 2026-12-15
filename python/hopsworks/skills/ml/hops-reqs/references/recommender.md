# Building the personalized recommender

The real-time example (`recs-example`) recommends H&M products to a shopper per
request. It follows the Decoding AI / Hopsworks course
(https://github.com/decodingai-magazine/personalized-recommender-course) on the
public H&M data, with the models in PyTorch and CatBoost and a JavaScript
storefront in place of the course's Streamlit UI. It is built phase
by phase like any real-time system, from the reference implementation in
[recommender/](recommender/):

| Phase | Builds | From |
| --- | --- | --- |
| `data` | `customers`, `articles`, `transactions` and `interactions`, online | `recommender/hm_features.py` |
| `features` | the `retrieval`, `customers` and `articles` feature views | `recommender/train_retrieval.py` |
| `train` | `query_model` (two-tower query tower), `candidate_embeddings` and `ranking_model` (CatBoost) | `recommender/train_retrieval.py`, `recommender/train_ranker.py` |
| `infer` | one deployment: retrieve, filter, rank | `recommender/predictor.py` |
| `app` | the JavaScript storefront | `recommender/app/` |

The names are fixed: the four feature groups, the three feature views and the
two models are the ones the deployment and the app read. Each job takes `--system <slug>`
and starts every description it writes with it, which is how a delete of the system with
its assets tells them from another system's. Copy each file into
the system (`src/<slug_pkg>/`, and `app/` for the storefront), set `DEPLOYMENT`
in `app/app.py` to the deployment's name, and change nothing else: the code is
tested as it is.

## Build order

The environments take the longest, about nine minutes for the two, and need only the slug and `requirements.txt`.
Start their chain as the build starts, before `reqs` (**The environments**), then go on: the training jobs need the features job and `<slug>-jobs-env`, of which the environment finishes last, and the deployment needs `<slug>-inference-env`.
While a job or an environment is still running, do what does not need it: the unit tests, the lint, the benchmark's record.

## data: the H&M files

Nothing is generated or uploaded: the files are public at
`https://repo.hops.works/dev/jdowling/h-and-m/` (`customers.csv`,
`articles.csv`, `transactions_train.csv`, and `images/`). `hm_features.py`
samples `--customers` customers (5,000 by default), streams the 3.5 GB
transactions file keeping only their purchases, and keeps the articles they
bought. A sample this size is too sparse for the two-tower model to beat
recommending the most popular articles, so it adds `--synthetic` purchases per
customer (30 by default), each a copy of one of the customer's own purchases
with the article swapped for a popular one of the same index and garment group,
marked `synthetic` in `transactions`. Then it generates clicks and ignores around
all purchases, as the course does. `transactions` and `interactions` get a
secondary index on `customer_id` (`online_config={"secondary_indexes":
[["customer_id"]]}`): the deployment and the app read a customer's rows online,
and the online key leads with the event time, so without it each read scans the
table. Each
data source records `status: present` and `data.<source>.writes` its group
once the job has run.

## The environments

`hm_features.py` needs only polars, numpy and the Hopsworks client, which
`python-feature-pipeline` ships, so the features job runs there and starts at once.
The two training jobs and the deployment need the CPU build of torch and CatBoost:
clone their environments in one background chain, one after the other, the jobs'
first since the training jobs need it first.

```bash
L=${HOPSFS_USER_HOME_DIR:-$HOME}/Logs/factory/<slug>; mkdir -p "$L"
( export HOPSWORKS_CERT_FOLDER=$(mktemp -d)
  hops env clone <slug>-jobs-env --from python-feature-pipeline \
    && hops env install <slug>-jobs-env -f requirements.txt; echo $? > "$L/env-jobs.exit"
  hops env clone <slug>-inference-env --from minimal-inference-pipeline \
    && hops env install <slug>-inference-env -f requirements.txt; echo $? > "$L/env-inference.exit" ) > "$L/envs.log" 2>&1 &
hops job deploy <slug>-features src/<slug_pkg>/hm_features.py --env python-feature-pipeline \
  --args "--system <slug> --customers 5000 --synthetic 30" --run
```

An environment's `.exit` file is the sign that it is ready: `0` is installed, another number failed and `envs.log` says why, and no file means it is still installing.
`cat "$L"/env-*.exit` reads them without waiting; to wait with nothing else to do, block on the file, for under ten minutes a call, and never on a search for the `hops env` process, which finds the shell that runs the search:

```bash
timeout 540 sh -c 'until [ -s "$0" ]; do sleep 5; done' "$L/env-jobs.exit"; cat "$L/env-jobs.exit"
```

`requirements.txt` is `recommender/requirements.txt`, copied into the system:
the CPU build of torch and CatBoost, on bases that already ship pandas, polars
and the Hopsworks client. Nothing trains or serves on a GPU, so the torch
bases, whose CUDA wheels are gigabytes, are not used. Clone one environment at
a time, and give the background chain its own `HOPSWORKS_CERT_FOLDER`: every `hops`
login rewrites the client's certificate files, so two at once in the same folder can
read a half-written one.
The app runs in `python-agent-pipeline`, which ships FastAPI.

## The jobs, in order

The ranker reads only the feature groups, never the query tower, so the two
training jobs run at the same time once the features job and `<slug>-jobs-env` are done:

```bash
hops job deploy <slug>-train-retrieval src/<slug_pkg>/train_retrieval.py --env <slug>-jobs-env \
  --args "--system <slug>" --run
hops job deploy <slug>-train-ranker src/<slug_pkg>/train_ranker.py --env <slug>-jobs-env \
  --args "--system <slug>" --run --wait
hops job history <slug>-train-retrieval      # wait for both before recording train
```

`train_retrieval.py` creates the feature views, trains the two towers with an
in-batch softmax loss, registers the query tower as `query_model` (TorchScript
plus the customer vocabulary, and the item tower with its vocabularies and the
catalogue's mean embedding, for the session) with `recall_at_100` on the real
purchases of the test split, and writes
the item tower's embedding of every trained article to `candidate_embeddings`,
whose vector index retrieval searches. Record the models in `training.models`, the
query tower's entry with `writes: {feature_group: candidate_embeddings, version: 1}`, and
the views in `training.feature_views`, so a delete of the system with its assets finds
them all. `train_ranker.py` trains CatBoost on each
customer's latest fifth of purchases against ten negatives per purchase drawn by
popularity, with the customer's taste as features: the share of their earlier
purchases with the article's colour, index group, garment group, product type
and section. Without the taste features the model sees only the article and the
customer's age, learns that black sells, and ranks black first for everyone; with
uniform negatives it learns popularity the same way. It registers
`ranking_model` with precision, recall, F1 and ROC-AUC, and `features.json`
naming the features, the categorical ones and the taste attributes. `requirements.targets` holds the ranker's
ROC-AUC target.

## infer: the deployment

```bash
hops deployment create ranking_model --name <alnum slug> --script src/<slug_pkg>/predictor.py \
  --env <slug>-inference-env --no-default-predictor
hops deployment start <alnum slug>
hops deployment predict <alnum slug> --data '{"instances": [{"customer_id": "<an id from customers>", "k": 12}]}'
```

A new deployment runs one replica and grows on load, and one replica misses the example's p99 at 10 qps (864 ms measured against 500), so the first benchmark fails and the deployment is resized only after it.
Give it two fixed replicas as soon as it is Running and before the benchmark, which `requirements.budget.inference.max_replicas` must allow, and record `inference.realtime: {deployment: <alnum slug>, model_version: <ranking model version>, replicas: 2, cores: 2}` with a `decisions` line, before the benchmark's bundle is made: the benchmark reads the deployment's name from it.

```python
import hopsworks

deployment = hopsworks.login().get_model_serving().get_deployment("<alnum slug>")
scaling = deployment.scaling_configuration
scaling.min_instances = 2
scaling.max_instances = 2
deployment.scaling_configuration = scaling
deployment.save(await_update=600)
```

A deployment that is Starting refuses the change: wait until `hops deployment status <alnum slug>` prints `Running`.

The benchmark is the template's `benchmarks/benchmark_inference.py` with the requests of `benchmark_requests.py`, `{customer_id, k: 12}` over customers drawn from `customers`.
Record its protocol while the training jobs run, then freeze it at the commit, bundle and run it as the job `<slug>-benchmark`:

```bash
python set.py 'inference.benchmark={file: benchmarks/benchmark_inference.py, job: <slug>-benchmark, requests: src/<slug_pkg>/benchmark_requests.py, protocol: {load: closed_loop, offered_qps: 10, concurrency: 8, duration_s: 60, warmup_s: 10, timeout_ms: 2000, min_requests: 500, location: in_cluster_job, errors: counted}, params: {duration_s: 60, qps: 10, entities: 500}}'
C=$(git rev-parse --short HEAD) && python set.py "inference.benchmark.protocol.frozen_at=$C" && git commit -qam "[<slug>] infer: benchmark protocol frozen"
python bundle.py make bench-1 --with-tests && hops files upload runs/bench-1/bundle.tar.gz Resources/<slug>/runs/bench-1/
hops job deploy <slug>-benchmark benchmarks/benchmark_inference.py --env <slug>-jobs-env \
  --args "--bundle Resources/<slug>/runs/bench-1/bundle.tar.gz --record" --run
```

It runs for about a hundred seconds: wait for it as the `/hops-build` rule on waiting says.

The job fails when the SLA does not hold, and `Resources/<slug>/runs/bench-1/result.json` is the `measured` row either way; a row is written once its execution is known, since one without an `execution` is refused.

The request is `{customer_id, k, recent}`, `recent` the page's clicks and
purchases, newest first; the reply is `{customer_id, items: [{article_id,
prod_name, product_type_name, colour_group_name, index_group_name,
garment_group_name, image_url, score, session_similarity, reason}], retrieved,
already_bought, session_items, timings_ms}`, with each stage's time (query,
retrieve, filter, rank).

The deployment follows the shopper's session: their clicks and purchases of the
last day, read from `interactions` and joined with `recent`, since a click
written a moment ago may not be in the online store yet. Each article has two
embeddings in `candidate_embeddings`, each with its own index: `embeddings`,
the item tower's output, searched by dot product with the customer's query; and
`session_embedding`, the same vector minus the catalogue's mean at unit length,
searched by cosine. Every item embedding shares one large direction, which hides
what tells a shoe from a sweater, so the session works on the centered ones: the
clicked articles' vectors come from the `session_embeddings` feature view, their
recency-weighted mean is blended into the customer's query, and the 50 articles
nearest to it in the `session_embedding` index join the candidates. Searching
the dot-product index with the centered vector instead returns poor neighbours,
because it lies away from every indexed vector. Articles the session already
showed and the shopper acted on are left out. Of the slots, half of those not
left to exploring go to the candidates most like the session (`reason:
session`), the rest to the highest purchase probability (`taste`), and a fifth
to candidates drawn at random from the remainder (`explore`). One shoe click
gives five to twelve shoes in twelve, mostly five to seven.

`hops deployment create` on an existing name keeps its script: to deploy a
changed `predictor.py`, `hops deployment delete <name> --yes` and create it again. `measured` gets the p99 of 50 requests over random customers against
`requirements.sla.realtime`: about 250 ms at p50 and 410 ms at p99 on the
example's data, most of it the two feature group reads by customer (purchases
and the session), each of which has the backend build its query. Since a request
mostly waits, `predict` is async and runs `recommend` on `RECS_WORKERS` (8) threads per
replica: on 2 replicas of 2 cores the benchmark measured 31 qps at p99 318 ms, where the
same replicas serving one request at a time completed 9 qps at p99 1.5 s. Keep it async.

## app: the storefront

Copy `recommender/app/` to `<slug>/app/` and deploy it as **hops-app** says, in
`python-agent-pipeline`. A customer picker (the 200 most active), product cards
ranked by the deployment, with Click and Buy, which record the action and ask
for new recommendations with the page's session, and New recommendations, which
records the cards shown and not touched as ignores. Cards chosen for the session
carry "Like your clicks" and exploration picks "Discover". Every action is written to
`interactions` in the online store (Buy also to `transactions`, so the next
request leaves the purchase out), which the deployment and the history panel
read. Last lookup is the deployment's own time for the latest request, the sum
of its stages, and the round trip under it the app's call to the deployment.
An app pod cannot write the offline Delta tables (it has no HopsFS
certificates for the client's direct write), so the shoppers' actions are not
training data until a job copies them offline.
