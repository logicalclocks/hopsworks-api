// The page asks the app's own server, which queries Trino (api/rows reads APP_TABLE); a
// relative URL keeps the Hopsworks proxy mount.
export async function getJSON(path) {
  const response = await fetch(path, { headers: { Accept: "application/json" } });
  const body = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(body.detail || `${response.status} ${response.statusText}`);
  return body;
}
