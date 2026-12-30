# hops semantic init

What `hops semantic init` writes and the flags it takes; the parent skill's "Start a project" section has the commands.

- It writes one file, `models/<name>.yml`, under `Resources/semantic/<name>` by default, registers that directory as the semantic project and compiles it; no `dbt_project.yml`.
- Each `--from-fg <fg>[:<version>]` becomes a dataset named after the feature group, with `source: ref('<fg>')`, `meta.hopsworks.version` pinned to the version given or the latest one, and `primary_key` the feature group's primary key.
- Each dataset gets a `row_count` calculation, `COUNT(*)`, so it serves one metric from the start, and a commented-out `SUM(<feature>)` calculation per numeric feature: uncomment the ones that mean something, give them labels and one-sentence descriptions, and delete the rest.
- Relationships, ratios, windows and saved queries are written by hand ([relationships.md](relationships.md), [calculations.md](calculations.md)); then `hops semantic compile <name> --wait`.
- `--repo new` needs `gh auth status` to pass (`github-login` in a Hopsworks terminal). It creates `hops-semantic-<name>`, or the next free name, pushes the scaffold, clones it into `Resources/semantic/<repository>`, and registers the clone, so a pull recompiles and each build records its commit. Hopsworks clones with the GitHub token in your account (`hops git provider list`); when there is none, init registers `gh auth token` after asking. `--yes` answers both questions.
- `--repo <url>` clones an existing repository and registers it as it is, without a scaffold.
- `--path` moves the scaffold; `--mode PINNED` and `--tag NAME=VALUE` work as on `hops semantic create`.
