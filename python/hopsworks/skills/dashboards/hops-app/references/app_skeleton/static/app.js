// No build step and no CDN: the app runs air-gapped. Every URL is relative so
// the Hopsworks proxy mount works without the app knowing its prefix.

export async function getJSON(path) {
  const response = await fetch(path, { headers: { Accept: "application/json" } });
  if (!response.ok) {
    const body = await response.json().catch(() => ({}));
    throw new Error(body.detail || `${response.status} ${response.statusText}`);
  }
  return response.json();
}

export function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

// Tabs (hops-app SKILL.md, "Tabs and the question box"): a click selects a tab and
// shows the panel its aria-controls names; the arrow keys, Home and End move along the
// list. Listening on the document covers tabs written into the page later.
document.addEventListener("click", (event) => {
  const tab = event.target.closest?.('.tabs [role="tab"]');
  if (!tab) return;
  for (const other of tab.closest(".tabs").querySelectorAll('[role="tab"]')) {
    const selected = other === tab;
    other.setAttribute("aria-selected", String(selected));
    other.tabIndex = selected ? 0 : -1;
    const panel = document.getElementById(other.getAttribute("aria-controls"));
    if (panel) panel.hidden = !selected;
  }
});
document.addEventListener("keydown", (event) => {
  const tab = event.target.closest?.('.tabs [role="tab"]');
  if (!tab) return;
  const tabs = [...tab.closest(".tabs").querySelectorAll('[role="tab"]')];
  const last = tabs.length - 1;
  const at = tabs.indexOf(tab);
  const to = { ArrowRight: at === last ? 0 : at + 1, ArrowLeft: at === 0 ? last : at - 1, Home: 0, End: last }[event.key];
  if (to === undefined) return;
  event.preventDefault();
  tabs[to].focus();
  tabs[to].click();
});
