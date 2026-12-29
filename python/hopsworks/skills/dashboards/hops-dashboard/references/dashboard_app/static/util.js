// Shared helpers: DOM and SVG builders, the JSON API, and number and period formatting.
// Everything that reaches the page goes through text nodes and attributes, never innerHTML.

export async function api(path, body, { signal } = {}) {
  const init = body === undefined ? {} : {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  };
  const res = await fetch(path, { ...init, signal });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    const detail = typeof data.detail === "string" ? data.detail : `${res.status} ${res.statusText}`;
    throw new Error(detail);
  }
  return data;
}

export function h(tag, attrs = {}, ...children) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v === undefined || v === null || v === false) continue;
    if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else if (k === "class") el.className = v;
    else if (k === "value") el.value = v;
    else el.setAttribute(k, v === true ? "" : v);
  }
  for (const c of children.flat()) {
    if (c !== null && c !== undefined && c !== false) el.append(c instanceof Node ? c : String(c));
  }
  return el;
}

export function s(tag, attrs = {}, ...children) {
  const el = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [k, v] of Object.entries(attrs)) if (v !== undefined && v !== null) el.setAttribute(k, v);
  for (const c of children.flat()) if (c !== null && c !== undefined) el.append(c instanceof Node ? c : String(c));
  return el;
}

export function cssVar(name, fallback) {
  const value = getComputedStyle(document.documentElement).getPropertyValue(name).trim();
  return value || fallback;
}

export function seriesColor(i) {
  return cssVar(`--series-${i % 6}`, ["#21b182", "#41b7dc", "#9b51e0", "#f2994a", "#186781", "#eb5757"][i % 6]);
}

// region Numbers

const usd0 = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD", maximumFractionDigits: 0 });
const usd2 = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD", minimumFractionDigits: 2, maximumFractionDigits: 2 });
const compact = new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 1 });
const whole = new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 });
const two = new Intl.NumberFormat("en-US", { maximumFractionDigits: 2 });
const pct = new Intl.NumberFormat("en-US", { style: "percent", minimumFractionDigits: 1, maximumFractionDigits: 1 });

// `short` is for axes, KPI tiles and bar labels: $28.1M rather than $28,104,233.
export function fmt(value, format, short = false) {
  if (value === null || value === undefined || value === "") return "–";
  if (typeof value !== "number") return String(value);
  switch (format) {
    case "usd":
      return short ? (value < 0 ? "-$" : "$") + compact.format(Math.abs(value)) : usd0.format(value);
    case "usd2":
      return short && Math.abs(value) >= 10000 ? (value < 0 ? "-$" : "$") + compact.format(Math.abs(value)) : usd2.format(value);
    case "percent":
      return pct.format(value);
    case "decimal":
      return short ? compact.format(value) : two.format(value);
    case "number":
      return short && Math.abs(value) >= 100000 ? compact.format(value) : whole.format(value);
    default:
      return short ? compact.format(value) : two.format(value);
  }
}

export function signed(value, format) {
  const text = fmt(Math.abs(value), format, true);
  return (value > 0 ? "+" : value < 0 ? "-" : "") + text;
}

// endregion

// region Periods

const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

export function asDate(value) {
  if (typeof value !== "string") return null;
  const m = value.match(/^(\d{4})-(\d{2})-(\d{2})/);
  return m ? { y: +m[1], m: +m[2], d: +m[3] } : null;
}

// A period start as its grain names it: Jan 2025, 2025 Q1, 2025, or the date.
export function period(value, grain) {
  const d = asDate(value);
  if (!d) return String(value ?? "–");
  if (grain === "year") return String(d.y);
  if (grain === "quarter") return `${d.y} Q${Math.floor((d.m - 1) / 3) + 1}`;
  if (grain === "month") return `${MONTHS[d.m - 1]} ${d.y}`;
  return `${d.y}-${String(d.m).padStart(2, "0")}-${String(d.d).padStart(2, "0")}`;
}

export function monthName(value) {
  const d = asDate(value);
  return d ? MONTHS[d.m - 1] : "";
}

// A day as an axis shows it: Dec 29.
export function dayName(value) {
  const d = asDate(value);
  return d ? `${MONTHS[d.m - 1]} ${d.d}` : String(value ?? "–");
}

// endregion

// Round numbers for an axis from lo to hi, about `count` of them.
export function ticks(lo, hi, count = 5) {
  if (!(hi > lo)) hi = lo + 1;
  const raw = (hi - lo) / count;
  const mag = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 2.5, 5, 10].map((f) => f * mag).find((f) => f >= raw) || raw;
  const out = [Math.floor(lo / step) * step];
  // The last tick is at or above `hi`, so nothing drawn runs past the top of the axis.
  while (out[out.length - 1] < hi - step * 1e-9) out.push(Math.round((out[out.length - 1] + step) / step) * step);
  return out;
}
