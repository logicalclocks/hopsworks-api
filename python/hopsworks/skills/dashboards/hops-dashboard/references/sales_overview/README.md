# Sales overview blueprint

The Dashboard factory's example: a custom dashboard of Pipeworks Supply, a fictional plumbing-supply wholesaler, over generated data.
It has the header, filter bar (period, segment, region), four KPIs with sparklines, net revenue by month, the change in net revenue by region, Trade against everyone else by region (a custom component) and products by quarter.

Its build, when `requirements.reference_code` is `sales_overview`:

1. **data:** run the generator as a job, which writes the offline feature group `pipeworks_order_lines` version 1 (two years, about 57,000 orders, 140,000 order lines; about a minute):

   ```bash
   hops job deploy <slug>-generate $SKILL/references/sales_overview/generate.py --args "--system <slug>" \
     --env python-feature-pipeline --upload-dir "${PWD#/hopsfs/}" --run --wait
   ```

   `--system` puts the slug in the feature group's description, which is how the system's teardown knows the group is its own.

   Record the feature group and the job in `outputs`, not in `data.reads`: this system made them, so they go with it, and the Factory draws them feeding the app.
2. **build:** copy this directory's content (`partials/`, `metrics/`, `components/`, `queries/`, `pages/`, `connection.yaml`, `theme.yaml`) into the system and the runtime into `app/`, then check (`build.md`).
   Change nothing else: the content is tested as it is.
3. **deploy** and **verify** as `build.md` says.
   A good question to ask: select "Change in net revenue by region" and ask which region drove the change.
