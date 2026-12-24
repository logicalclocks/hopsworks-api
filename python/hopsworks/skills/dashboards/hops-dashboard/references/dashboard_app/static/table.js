// Tables: the pivot table, with its period columns grouped under their year, and the plain data table.

import { asDate, cssVar, fmt, h, period } from "./util.js";

// Pivot: rows are [...row dimensions, column key, value]; totals are [...row dimensions, value].
export function pivotTable(el, data, panel) {
  el.replaceChildren();
  const dims = data.rows_by;
  const format = data.metrics?.[0]?.format;
  const grain = data.grain;
  const keyOf = (r) => JSON.stringify(r.slice(0, dims.length));
  const columns = [...new Set(data.rows.map((r) => r[dims.length]))].sort();
  const cells = new Map(data.rows.map((r) => [keyOf(r) + "|" + r[dims.length], r[dims.length + 1]]));
  const totals = new Map((data.totals || []).map((r) => [keyOf(r), r[dims.length]]));
  const rowKeys = [...new Map(data.rows.map((r) => [keyOf(r), r.slice(0, dims.length)])).values()];
  rowKeys.sort((a, b) => a.join("\u0000").localeCompare(b.join("\u0000")));
  if (!rowKeys.length) {
    el.append(h("div", { class: "empty" }, "No data for these filters"));
    return;
  }
  const max = Math.max(...data.rows.map((r) => Math.abs(r[dims.length + 1] ?? 0))) || 1;
  const accent = cssVar("--primary", "#1eb182");
  const head = [];
  if (grain && grain !== "year") {
    const years = [];
    for (const c of columns) {
      const y = asDate(c)?.y;
      if (years.length && years[years.length - 1][0] === y) years[years.length - 1][1] += 1;
      else years.push([y, 1]);
    }
    head.push(h("tr", {}, dims.map(() => h("th", {})), years.map(([y, n]) => h("th", { colspan: n, class: "group" }, String(y))), h("th", {})));
  }
  const label = (c) => {
    if (!grain) return String(c);
    const text = period(c, grain);
    return grain === "quarter" ? text.replace(/^\d{4} /, "") : grain === "month" ? text.slice(0, 3) : text;
  };
  const labels = data.labels || {};
  head.push(h("tr", {}, dims.map((d) => h("th", { class: "dim" }, labels[d] || d.replace(/_/g, " "))), columns.map((c) => h("th", { class: "num" }, label(c))), h("th", { class: "num" }, "Total")));
  let previous = [];
  const body = rowKeys.map((key) => {
    const shown = key.map((v, i) => (i < key.length - 1 && key.slice(0, i + 1).join("\u0000") === previous.slice(0, i + 1).join("\u0000") ? "" : String(v ?? "–")));
    previous = key;
    const id = JSON.stringify(key);
    return h(
      "tr",
      {},
      shown.map((v) => h("td", { class: "dim" }, v)),
      columns.map((c) => {
        const v = cells.get(id + "|" + c);
        const share = typeof v === "number" ? Math.abs(v) / max : 0;
        return h("td", { class: "num", style: `background: color-mix(in srgb, ${accent} ${Math.round(share * 38)}%, transparent)` }, fmt(v, format, true));
      }),
      h("td", { class: "num total" }, fmt(totals.get(id), format, true)),
    );
  });
  el.append(h("div", { class: "table-wrap" }, h("table", { class: "pivot" }, h("thead", {}, head), h("tbody", {}, body))));
}

// Data table: the columns and rows as they came, numbers formatted by the metric they show.
export function dataTable(el, data) {
  el.replaceChildren();
  const formats = Object.fromEntries((data.metrics || []).map((m) => [m.name, m.format]));
  const labels = { ...(data.labels || {}), ...Object.fromEntries((data.metrics || []).map((m) => [m.name, m.label])) };
  if (!data.rows.length) {
    el.append(h("div", { class: "empty" }, "No data for these filters"));
    return;
  }
  el.append(
    h(
      "div",
      { class: "table-wrap" },
      h(
        "table",
        {},
        h("thead", {}, h("tr", {}, data.columns.map((c) => h("th", { class: formats[c] ? "num" : "" }, labels[c] || c.replace(/_/g, " "))))),
        h(
          "tbody",
          {},
          data.rows.map((r) =>
            h("tr", {}, r.map((v, i) => {
              const f = formats[data.columns[i]];
              return h("td", { class: typeof v === "number" ? "num" : "" }, typeof v === "number" ? fmt(v, f || "decimal") : String(v ?? "–"));
            })),
          ),
        ),
      ),
    ),
  );
}
