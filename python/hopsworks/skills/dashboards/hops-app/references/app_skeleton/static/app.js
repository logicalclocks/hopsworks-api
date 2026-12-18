// No build step and no CDN: the app runs air-gapped. Every URL is relative so
// the Hopsworks proxy mount works without the app knowing its prefix. An agent's reply is
// Markdown, shown with renderMarkdown (marked and DOMPurify, in static/vendor/).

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

// An agent's reply is model output, so untrusted: marked turns its Markdown into HTML and
// DOMPurify removes scripts, event handlers, styles, images and forms before it reaches the
// page. Tables get the skeleton's table look and scroll in .table-wrap; code is .markdown pre.
export function renderMarkdown(element, text) {
  const html = marked.parse(String(text ?? ""), { async: false, gfm: true, breaks: true });
  const clean = DOMPurify.sanitize(html, {
    USE_PROFILES: { html: true },
    FORBID_TAGS: ["style", "img", "form", "input", "button", "textarea", "select"],
    FORBID_ATTR: ["style"],
    RETURN_DOM_FRAGMENT: true,
  });
  // A link opens in its own tab with no opener or referrer, so a click does not hand this
  // page to a URL the reply chose.
  for (const link of clean.querySelectorAll("a[href]")) {
    link.target = "_blank";
    link.rel = "noopener noreferrer";
  }
  for (const table of clean.querySelectorAll("table")) {
    const wrap = el("div", "table-wrap");
    table.replaceWith(wrap);
    wrap.append(table);
  }
  element.classList.add("markdown");
  element.replaceChildren(clean);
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
