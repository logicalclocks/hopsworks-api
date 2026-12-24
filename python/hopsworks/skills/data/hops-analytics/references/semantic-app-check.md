# Checking a deployed semantic chat app

The app phase of `/hops-semantic-layer` asks the deployed app as yourself, through the Hopsworks proxy, which adds your member token to each request.
The check uses the SDK's private proxy helpers in `ontology_api` on purpose: no public call of the SDK sends a request to an app through the proxy, and these reach any app of the project.

```python
import hopsworks
from hopsworks_common.core import ontology_api

APP = "<app.name>"
hopsworks.login()
catalog = ontology_api._get(APP, "api/catalog")
print([t["name"] for t in catalog["tables"]], catalog["llm"])
query = {"table": "order_items", "metrics": ["revenue"], "group_by": ["DATE_TRUNC('month', ordered_at)"]}
print(ontology_api._post(APP, "api/run", {"query": query})["rows"][:3])
if catalog["llm"]["configured"]:
    print(ontology_api._post(APP, "api/ask", {"question": "Net revenue by month over the last 12 months"})["kind"])
```

The catalog lists the semantic project's tables, `/api/run` returns rows and `/api/ask` prints `answer`.
