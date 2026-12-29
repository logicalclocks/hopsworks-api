// The charts, drawn as SVG at the width of their panel: sparkline, line, bar, waterfall and diverging bar.
// Each takes the element to draw in and the panel's data as /api/panels returns it.

import { cssVar, dayName, fmt, h, monthName, period, s, seriesColor, signed, ticks } from "./util.js";

const FONT = 11;

function size(el, height) {
  const width = Math.max(240, Math.floor(el.clientWidth || el.parentElement?.clientWidth || 600));
  return { width, height };
}

function axisColor() {
  return { grid: cssVar("--grid", "#e5e5e5"), text: cssVar("--muted-foreground", "#737373") };
}

function tooltip(el) {
  let tip = el.querySelector(".tip");
  if (!tip) {
    tip = h("div", { class: "tip", role: "status", hidden: true });
    el.append(tip);
  }
  return tip;
}

function legend(items) {
  return h(
    "div",
    { class: "legend" },
    items.map(([label, color]) => h("span", { class: "key" }, h("i", { style: `background:${color}` }), label)),
  );
}

export function sparkline(el, values) {
  el.replaceChildren();
  const nums = values.filter((v) => typeof v === "number");
  if (nums.length < 2) return;
  const width = 72;
  const height = 26;
  const lo = Math.min(...nums);
  const hi = Math.max(...nums);
  const span = hi - lo || 1;
  const points = values
    .map((v, i) => (typeof v === "number" ? `${(i / (values.length - 1)) * width},${height - 2 - ((v - lo) / span) * (height - 4)}` : null))
    .filter(Boolean)
    .join(" ");
  el.append(s("svg", { viewBox: `0 0 ${width} ${height}`, width, height, "aria-hidden": "true" },
    s("polyline", { points, fill: "none", stroke: cssVar("--primary", "#1eb182"), "stroke-width": 1.5 })));
}

// Line chart: data.columns are [x, by?, ...metrics]; one line per metric, or per value of `by`.
export function lineChart(el, data, panel) {
  el.replaceChildren();
  const x = data.x;
  const by = (data.by || [])[0];
  const metrics = data.metrics || [];
  const format = metrics[0]?.format;
  const xs = [...new Set(data.rows.map((r) => r[0]))].sort();
  let series;
  if (by) {
    const names = [...new Set(data.rows.map((r) => r[1]))];
    series = names.map((name, i) => {
      const byX = new Map(data.rows.filter((r) => r[1] === name).map((r) => [r[0], r[2]]));
      return { label: String(name), color: seriesColor(i), values: xs.map((v) => byX.get(v) ?? null) };
    });
  } else {
    series = metrics.map((m, i) => {
      const byX = new Map(data.rows.map((r) => [r[0], r[1 + i]]));
      return { label: m.label, color: i === 0 ? cssVar("--primary", "#1eb182") : seriesColor(i), values: xs.map((v) => byX.get(v) ?? null) };
    });
  }
  if (!xs.length) return empty(el);
  const { width, height } = size(el, 280);
  const m = { l: 60, r: 16, t: 20, b: 30 };
  const all = series.flatMap((sr) => sr.values).filter((v) => typeof v === "number");
  const yt = ticks(Math.min(0, ...all), Math.max(...all));
  const lo = yt[0];
  const hi = yt[yt.length - 1];
  const px = (i) => m.l + (xs.length === 1 ? (width - m.l - m.r) / 2 : (i / (xs.length - 1)) * (width - m.l - m.r));
  const py = (v) => m.t + (1 - (v - lo) / (hi - lo || 1)) * (height - m.t - m.b);
  const { grid, text } = axisColor();
  const svg = s("svg", { viewBox: `0 0 ${width} ${height}`, width: "100%", height, role: "img", "aria-label": panel.title });
  for (const t of yt) {
    svg.append(s("line", { x1: m.l, x2: width - m.r, y1: py(t), y2: py(t), stroke: grid }));
    svg.append(s("text", { x: m.l - 8, y: py(t) + 4, "text-anchor": "end", fill: text, "font-size": FONT }, fmt(t, format, true)));
  }
  const room = Math.max(2, Math.floor((width - m.l - m.r) / 56));
  const every = Math.max(1, Math.ceil(xs.length / room));
  // Months are labelled at quarter starts once they crowd, January as its year: Oct, 2025, Apr, Jul.
  const quarterly = x === "month" && xs.length > room;
  xs.forEach((v, i) => {
    if (quarterly ? !["Jan", "Apr", "Jul", "Oct"].includes(monthName(v)) : i % every) return;
    const label = x === "month"
      ? (monthName(v) === "Jan" ? period(v, "year") : monthName(v))
      : x === "week" || x === "day" ? dayName(v) : period(v, x);
    svg.append(s("text", { x: px(i), y: height - 8, "text-anchor": "middle", fill: text, "font-size": FONT }, label));
  });
  for (const sr of series) {
    const d = sr.values
      .map((v, i) => (typeof v === "number" ? `${px(i)},${py(v)}` : null))
      .filter(Boolean)
      .join(" ");
    svg.append(s("polyline", { points: d, fill: "none", stroke: sr.color, "stroke-width": 2, "stroke-linejoin": "round" }));
    // A series with one point has no line to draw.
    const points = sr.values.flatMap((v, i) => (typeof v === "number" ? [[px(i), py(v)]] : []));
    if (points.length === 1) svg.append(s("circle", { cx: points[0][0], cy: points[0][1], r: 3, fill: sr.color }));
  }
  const cursor = s("line", { y1: m.t, y2: height - m.b, stroke: text, "stroke-dasharray": "3 3", visibility: "hidden" });
  svg.append(cursor);
  const tip = tooltip(el);
  svg.addEventListener("mousemove", (event) => {
    const box = svg.getBoundingClientRect();
    const xPos = ((event.clientX - box.left) / box.width) * width;
    const i = Math.max(0, Math.min(xs.length - 1, Math.round(((xPos - m.l) / (width - m.l - m.r)) * (xs.length - 1))));
    cursor.setAttribute("x1", px(i));
    cursor.setAttribute("x2", px(i));
    cursor.setAttribute("visibility", "visible");
    tip.replaceChildren(h("b", {}, period(xs[i], x)), ...series.map((sr) => h("div", {}, `${sr.label}: ${fmt(sr.values[i], format)}`)));
    tip.style.left = `${(px(i) / width) * 100}%`;
    tip.hidden = false;
  });
  svg.addEventListener("mouseleave", () => {
    cursor.setAttribute("visibility", "hidden");
    tip.hidden = true;
  });
  if (series.length > 1) el.append(legend(series.map((sr) => [sr.label, sr.color])));
  el.prepend(svg);
}

// The most bars a bar chart and a diverging bar chart draw; the panel's note says when there are more.
export const MAX_BARS = 40;
export const MAX_DIVERGING = 30;

// Bar chart: rows are [category, value, ...]; vertical bars, or horizontal ones with `panel.horizontal`.
export function barChart(el, data, panel) {
  el.replaceChildren();
  const format = data.metrics?.[0]?.format;
  const rows = data.rows.slice(0, MAX_BARS);
  if (!rows.length) return empty(el);
  if (panel.horizontal) return horizontalBars(el, rows, format, panel);
  const { width, height } = size(el, 260);
  const m = { l: 60, r: 12, t: 14, b: 46 };
  const yt = ticks(Math.min(0, ...rows.map((r) => r[1] ?? 0)), Math.max(0, ...rows.map((r) => r[1] ?? 0)));
  const lo = yt[0];
  const hi = yt[yt.length - 1];
  const py = (v) => m.t + (1 - (v - lo) / (hi - lo || 1)) * (height - m.t - m.b);
  const band = (width - m.l - m.r) / rows.length;
  const { grid, text } = axisColor();
  const svg = s("svg", { viewBox: `0 0 ${width} ${height}`, width: "100%", height, role: "img", "aria-label": panel.title });
  for (const t of yt) {
    svg.append(s("line", { x1: m.l, x2: width - m.r, y1: py(t), y2: py(t), stroke: grid }));
    svg.append(s("text", { x: m.l - 8, y: py(t) + 4, "text-anchor": "end", fill: text, "font-size": FONT }, fmt(t, format, true)));
  }
  rows.forEach((r, i) => {
    const v = r[1] ?? 0;
    const x0 = m.l + i * band + band * 0.15;
    svg.append(s("rect", { x: x0, width: band * 0.7, y: Math.min(py(v), py(0)), height: Math.abs(py(v) - py(0)), fill: cssVar("--primary", "#1eb182") },
      s("title", {}, `${r[0]}: ${fmt(v, format)}`)));
    svg.append(s("text", { x: x0 + band * 0.35, y: height - m.b + 14, "text-anchor": "end", fill: text, "font-size": FONT,
      transform: `rotate(-35 ${x0 + band * 0.35} ${height - m.b + 14})` }, truncate(String(r[0]), 18)));
  });
  el.append(svg);
}

function horizontalBars(el, rows, format, panel) {
  const rowHeight = 24;
  const { width } = size(el, 0);
  const height = rows.length * rowHeight + 10;
  const m = { l: 130, r: 70 };
  // Bars grow from zero: to the right for a positive value, to the left for a negative one.
  const lo = Math.min(0, ...rows.map((r) => r[1] ?? 0));
  const hi = Math.max(0, ...rows.map((r) => r[1] ?? 0));
  const px = (v) => m.l + ((v - lo) / (hi - lo || 1)) * (width - m.l - m.r);
  const { text } = axisColor();
  const svg = s("svg", { viewBox: `0 0 ${width} ${height}`, width: "100%", height, role: "img", "aria-label": panel.title });
  rows.forEach((r, i) => {
    const y = 5 + i * rowHeight;
    const v = r[1] ?? 0;
    svg.append(s("text", { x: m.l - 8, y: y + 15, "text-anchor": "end", fill: text, "font-size": FONT }, truncate(String(r[0]), 20)));
    svg.append(s("rect", { x: Math.min(px(0), px(v)), y: y + 3, width: Math.abs(px(v) - px(0)), height: rowHeight - 8, fill: cssVar("--primary", "#1eb182") }));
    const after = v >= 0;
    svg.append(s("text", { x: after ? px(v) + 6 : px(v) - 6, y: y + 15, "text-anchor": after ? "start" : "end", fill: text, "font-size": FONT }, fmt(r[1], format, true)));
  });
  el.append(svg);
}

// Waterfall: rows are [category, current, previous, change], and `net_change` is the change of the two periods' totals.
// For an additive metric the changes add up to it and are drawn as steps, the values a cut left out as one more;
// for any other metric each change is drawn from zero, beside the overall change.
export function waterfall(el, data, panel) {
  el.replaceChildren();
  const format = data.metrics?.[0]?.format;
  const steps = data.rows.filter((r) => r[3] != null).map((r) => [String(r[0]), r[3]]);
  if (data.other_change != null) steps.push(["Other values", data.other_change]);
  if (!steps.length && data.net_change == null) return empty(el);
  const bars = [];
  let level = 0;
  for (const [label, delta] of steps) {
    const from = data.additive ? level : 0;
    bars.push({ label, from, to: from + delta, kind: delta >= 0 ? "up" : "down", delta });
    level += delta;
  }
  if (data.net_change != null) {
    const label = data.additive ? "Net change" : "Overall change";
    bars.push({ label, from: 0, to: data.net_change, kind: "total", delta: data.net_change });
  }
  const colors = { up: cssVar("--positive", "#21b182"), down: cssVar("--negative", "#eb5757"), total: cssVar("--total", "#186781") };
  const { width, height } = size(el, 280);
  const m = { l: 60, r: 12, t: 30, b: 52 };
  const values = bars.flatMap((b) => [b.from, b.to]);
  const yt = ticks(Math.min(0, ...values), Math.max(0, ...values));
  const lo = yt[0];
  const hi = yt[yt.length - 1];
  const py = (v) => m.t + (1 - (v - lo) / (hi - lo || 1)) * (height - m.t - m.b);
  const band = (width - m.l - m.r) / bars.length;
  const { grid, text } = axisColor();
  const svg = s("svg", { viewBox: `0 0 ${width} ${height}`, width: "100%", height, role: "img", "aria-label": panel.title });
  for (const t of yt) {
    svg.append(s("line", { x1: m.l, x2: width - m.r, y1: py(t), y2: py(t), stroke: grid }));
    svg.append(s("text", { x: m.l - 8, y: py(t) + 4, "text-anchor": "end", fill: text, "font-size": FONT }, fmt(t, format, true)));
  }
  bars.forEach((b, i) => {
    const x0 = m.l + i * band + band * 0.18;
    const top = py(Math.max(b.from, b.to));
    svg.append(s("rect", { x: x0, width: band * 0.64, y: top, height: Math.max(1, Math.abs(py(b.from) - py(b.to))), fill: colors[b.kind] },
      s("title", {}, `${b.label}: ${signed(b.delta, format)}`)));
    svg.append(s("text", { x: x0 + band * 0.32, y: top - 5, "text-anchor": "middle", fill: text, "font-size": FONT }, signed(b.delta, format)));
    svg.append(s("text", { x: x0 + band * 0.32, y: height - m.b + 14, "text-anchor": "end", fill: text, "font-size": FONT,
      transform: `rotate(-35 ${x0 + band * 0.32} ${height - m.b + 14})` }, truncate(b.label, 16)));
  });
  el.append(legend([["Increase", colors.up], ["Decrease", colors.down], ["Total", colors.total]]), svg);
  if (data.current) el.append(h("div", { class: "note" }, `${data.current} against ${data.previous}`));
  if (data.additive === false) {
    el.append(h("div", { class: "note" }, "This metric is not a sum or a count: the changes by value do not add up to the overall change."));
  }
}

// Diverging bar: rows are [category, left, right]; the left series grows to the left of a shared axis.
export function divergingBar(el, data, panel) {
  el.replaceChildren();
  const format = data.metrics?.[0]?.format;
  const rows = data.rows.slice(0, MAX_DIVERGING);
  if (!rows.length) return empty(el);
  const rowHeight = 30;
  const { width } = size(el, 0);
  const height = rows.length * rowHeight + 24;
  const m = { l: 100, r: 16 };
  // One scale for both sides, so equal values are equal bars; the centre line sits where each side's largest fits.
  const leftMax = Math.max(...rows.map((r) => Math.abs(r[1] ?? 0)));
  const rightMax = Math.max(...rows.map((r) => Math.abs(r[2] ?? 0)));
  const scale = Math.max(0, width - m.l - m.r - 46 - 40) / (leftMax + rightMax || 1);
  const mid = m.l + 46 + leftMax * scale;
  const left = seriesColor(0);
  const right = seriesColor(1);
  const { grid, text } = axisColor();
  const svg = s("svg", { viewBox: `0 0 ${width} ${height}`, width: "100%", height, role: "img", "aria-label": panel.title });
  svg.append(s("line", { x1: mid, x2: mid, y1: 0, y2: height - 20, stroke: grid }));
  rows.forEach((r, i) => {
    const y = i * rowHeight + 4;
    const lw = Math.abs(r[1] ?? 0) * scale;
    const rw = Math.abs(r[2] ?? 0) * scale;
    svg.append(s("text", { x: m.l - 10, y: y + 17, "text-anchor": "end", fill: text, "font-size": FONT }, truncate(String(r[0]), 14)));
    svg.append(s("rect", { x: mid - lw, y: y + 3, width: lw, height: rowHeight - 8, fill: left, rx: 2 },
      s("title", {}, `${r[0]}, ${data.left_label}: ${fmt(r[1], format)}`)));
    svg.append(s("rect", { x: mid, y: y + 3, width: rw, height: rowHeight - 8, fill: right, rx: 2 },
      s("title", {}, `${r[0]}, ${data.right_label}: ${fmt(r[2], format)}`)));
    svg.append(s("text", { x: mid - lw - 6, y: y + 17, "text-anchor": "end", fill: text, "font-size": FONT }, fmt(r[1], format, true)));
    svg.append(s("text", { x: mid + rw + 6, y: y + 17, fill: text, "font-size": FONT }, fmt(r[2], format, true)));
  });
  el.append(legend([[data.left_label, left], [data.right_label, right]]), svg);
}

export function empty(el, message = "No data for these filters") {
  el.replaceChildren(h("div", { class: "empty" }, message));
}

function truncate(text, n) {
  return text.length > n ? `${text.slice(0, n - 1)}…` : text;
}
