# hops semantic init

What `hops semantic init` writes and the flags it takes; the parent skill's "Start a project" section has the commands.

- Each feature group becomes a semantic model pinned to its version (`config.meta.hopsworks.feature_group` and `version`): its primary key is the primary entity, a column named like another model's single-column key a foreign entity, its `event_time` the time dimension (day grain) behind `metric_time`, each string feature a categorical dimension, and a row count and a sum per numeric feature its measures.
- A feature group without an `event_time` gets dimensions but no measures, and still serves as a dimension table that other models join to. Add its measures by hand: they have no time, or take a parent's date with `agg_time_dimension: <entity>__<time dimension>` ([feature-groups.md](feature-groups.md)). One whose `event_time` is not a timestamp or date gets no measures either, and a measure added there must name an `agg_time_dimension`.
- Element names are the column names in lower snake case.
  A name the compiler refuses ([naming.md](naming.md)) gets a `_value` suffix: a one-letter `x`, a time grain such as `day` or `month`, `metric_time`, or an SQL keyword such as `select`.
  A key `day_id` keeps its column name as the entity, since `day` is refused.
- A name already in use is prefixed with the model name: within a model, as another kind of element in another model (a string `customer` beside the `customer` entity of another model), as a measure in any model, or as a dimension of another model with the same primary entity (two versions of one feature group).
- `--repo new` needs `gh auth status` to pass (`github-login` in a Hopsworks terminal). It creates `hops-semantic-<name>`, or the next free name, pushes the scaffold, clones it into `Resources/semantic/<repository>`, and registers the clone, so a pull recompiles and each build records its commit. Hopsworks clones with the GitHub token in your account (`hops git provider list`); when there is none, init registers `gh auth token` after asking. `--yes` answers both questions.
- `--path` moves the scaffold; `--mode PINNED` and `--tag NAME=VALUE` work as on `hops semantic create`.
