# Sales overview blueprint

The Dashboard factory's example: a custom dashboard of Pipeworks Supply, a fictional plumbing-supply wholesaler, over generated data.
It has the header, filter bar (period, segment, region), four KPIs with sparklines, net revenue by month, the change in net revenue by region, Trade against everyone else by region (a custom component) and products by quarter.

Its build, when `requirements.reference_code` is `sales_overview`:

1. **data:** run the generator as a job, which writes the system's own offline feature group, `<slug>_order_lines` version 1 with the slug's dashes as underscores (`sales-overview` writes `sales_overview_order_lines`; two years, about 57,000 orders, 140,000 order lines; about a minute):

   ```bash
   hops job deploy <slug>-generate $SKILL/references/sales_overview/generate.py --args "--system <slug>" \
     --env python-feature-pipeline --upload-dir "${PWD#/hopsfs/}" --run --wait
   ```

   The group's description says the system generated it, which is how a rerun and the system's teardown know the group is its own.
   When a group of that name exists and its description does not say so, the job fails and writes nothing: another system or a user made it, so build the dashboard under another slug.

   Record the feature group and the job in `outputs` with the IDs `hops fg info <slug>_order_lines --version 1` and `hops job info <slug>-generate` show (`feature_groups: [{name: <slug>_order_lines, version: 1, id}]`, `jobs: [{name: <slug>-generate, id}]`), not in `data.reads`: this system made them, so they go with it, and the Factory draws them feeding the app.
   The system's teardown deletes each only while its name still has the recorded ID.
2. **build:** write this directory's content (`partials/`, `metrics/`, `components/`, `queries/`, `pages/`, `connection.yaml`, `theme.yaml`) into the system, its query reading the system's group, and copy the runtime into `app/`, then check (`build.md`):

   ```bash
   python $SKILL/references/sales_overview/generate.py --system <slug> --content .
   ```

   Change nothing else: the content is tested as it is.
3. **deploy** and **verify** as `build.md` says.
   A good question to ask: select "Change in net revenue by region" and ask which region drove the change.
