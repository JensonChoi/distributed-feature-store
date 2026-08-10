const state = { data: null, kind: "all", query: "" };
const byId = (id) => document.getElementById(id);
const el = (tag, className, text) => {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
};
const labels = {
  entity: "Entity", batch_source: "Batch source", stream_source: "Stream source",
  feature_view: "Feature view", feature_service: "Feature service",
};

function relativeTime(value) {
  if (!value) return "Never";
  const seconds = Math.max(0, (Date.now() - new Date(value).getTime()) / 1000);
  if (seconds < 60) return `${Math.floor(seconds)}s ago`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m ago`;
  if (seconds < 86400) return `${Math.floor(seconds / 3600)}h ago`;
  return `${Math.floor(seconds / 86400)}d ago`;
}
function age(value) {
  if (value === null || value === undefined) return "No materialization";
  if (value < 60) return `${Math.round(value)} sec`;
  if (value < 3600) return `${Math.round(value / 60)} min`;
  if (value < 86400) return `${(value / 3600).toFixed(1)} hr`;
  return `${(value / 86400).toFixed(1)} days`;
}
function renderSummary() {
  const summary = state.data.summary;
  const items = [
    [summary.feature_views, "Feature views", `${summary.feature_versions} pinned versions`],
    [summary.features, "Features", `${summary.feature_services} serving contracts`],
    [summary.sources, "Data sources", `${summary.entities} registered entities`],
    [summary.active_jobs, "Active jobs", `${summary.deprecated_objects} deprecated objects`],
  ];
  byId("summary").replaceChildren(...items.map(([value, label, note]) => {
    const card = el("article", "summary-card");
    card.append(el("strong", "", String(value)), el("span", "", label), el("small", "", note));
    return card;
  }));
}
function matchesKind(object) {
  if (state.kind === "all") return true;
  if (state.kind === "source") return object.kind.endsWith("_source");
  return object.kind === state.kind;
}
function detailLine(object) {
  const spec = object.spec;
  if (object.kind === "entity") return Object.keys(spec.join_keys || {}).join(", ");
  if (object.kind.endsWith("_source")) return spec.uri || spec.topic || "Configured source";
  if (object.kind === "feature_view") return `${spec.entity} · ${spec.batch_source}`;
  return (spec.features || []).join(", ");
}
function objectCount(object) {
  if (object.kind === "feature_view") return `${object.spec.features.length} features`;
  if (object.kind === "feature_service") return `${object.spec.features.length} refs`;
  if (object.kind === "entity") return `${Object.keys(object.spec.join_keys).length} keys`;
  return object.version || "configured";
}
function renderCatalog() {
  const query = state.query.toLowerCase();
  const objects = state.data.objects.filter((object) => {
    const haystack = [object.ref, object.description, ...object.owners,
      ...Object.entries(object.tags).flat(), JSON.stringify(object.spec)].join(" ").toLowerCase();
    return matchesKind(object) && haystack.includes(query);
  });
  byId("catalog-count").textContent = `${objects.length} of ${state.data.objects.length} objects`;
  byId("catalog-empty").hidden = objects.length !== 0;
  byId("catalog-grid").replaceChildren(...objects.map((object) => {
    const card = el("button", "object-card"); card.type = "button";
    card.addEventListener("click", () => showDetail(object));
    const top = el("div", "card-top");
    top.append(el("span", "kind", labels[object.kind]), el("span", `status ${object.status}`, object.status));
    const title = object.version ? `${object.name}@${object.version}` : object.name;
    const foot = el("div", "card-foot");
    foot.append(el("span", "", object.owners[0] || "unowned"), el("span", "", objectCount(object)));
    card.append(top, el("h3", "", title), el("p", "", object.description || detailLine(object)), foot);
    return card;
  }));
}
function renderLineage() {
  const rows = state.data.lineage.map((edge) => {
    const row = el("div", "lineage-row");
    row.append(el("div", "lineage-node", edge.source), el("div", "lineage-link", edge.relationship),
      el("div", "lineage-node", edge.target));
    return row;
  });
  if (!rows.length) rows.push(el("div", "empty-state", "Lineage appears when feature views are registered."));
  byId("lineage-board").replaceChildren(...rows);
}
function renderFreshness() {
  const cards = state.data.freshness.map((item) => {
    const card = el("article", "freshness-card"); const header = el("header");
    header.append(el("strong", "", item.feature_view),
      el("span", `status ${item.active_job_id ? "deprecated" : "active"}`, item.active_job_id ? "updating" : "steady"));
    const value = el("div", `freshness-value ${item.watermark ? "" : "unknown"}`, age(item.watermark_age_seconds));
    const details = el("div", "freshness-details"); const source = el("div"); const job = el("div");
    source.append(el("span", "", "Source freshness"), el("strong", "", age(item.source_age_seconds)));
    job.append(el("span", "", "Last successful job"), el("strong", "", item.last_successful_job_id || "—"));
    details.append(source, job); card.append(header, value, details); return card;
  });
  if (!cards.length) cards.push(el("div", "empty-state", "No feature views are registered yet."));
  byId("freshness-grid").replaceChildren(...cards);
}
function renderJobs() {
  const rows = state.data.recent_jobs.map((job) => {
    const row = el("tr"); const idCell = el("td", "job-id", job.id.slice(0, 8)); idCell.title = job.id;
    const progressCell = el("td"); const track = el("div", "progress-track");
    const fill = el("div", "progress-fill"); fill.style.width = `${job.progress.percentage}%`;
    track.append(fill); progressCell.append(track);
    row.append(idCell, el("td", "", job.kind.replaceAll("_", " ")),
      el("td", `status ${job.status}`, job.status), progressCell, el("td", "", relativeTime(job.created_at)));
    return row;
  });
  if (!rows.length) { const row = el("tr"); const cell = el("td", "", "No jobs have been submitted.");
    cell.colSpan = 5; row.append(cell); rows.push(row); }
  byId("jobs-body").replaceChildren(...rows);
}
function field(label, value) {
  const wrapper = el("div", "detail-field");
  wrapper.append(el("span", "", label), el("strong", "", value || "—")); return wrapper;
}
function showDetail(object) {
  byId("detail-kind").textContent = labels[object.kind];
  byId("detail-title").textContent = object.version ? `${object.name}@${object.version}` : object.name;
  const grid = el("div", "detail-grid");
  grid.append(field("Lifecycle", object.status), field("Owners", object.owners.join(", ") || "Unowned"),
    field("Created", new Date(object.created_at).toLocaleString()),
    field("Updated", object.updated_at ? new Date(object.updated_at).toLocaleString() : "Never"));
  const tags = el("div", "tags");
  Object.entries(object.tags).forEach(([key, value]) => tags.append(el("span", "tag", `${key}: ${value}`)));
  byId("detail-content").replaceChildren(grid, tags, el("p", "section-index", "IMMUTABLE SPECIFICATION"),
    el("pre", "", JSON.stringify(object.spec, null, 2)));
  byId("detail-dialog").showModal();
}
function render() {
  renderSummary(); renderCatalog(); renderLineage(); renderFreshness(); renderJobs();
  byId("generated-at").textContent = `Snapshot ${new Date(state.data.generated_at).toLocaleString()} · UTC normalized`;
}
document.querySelectorAll(".filter").forEach((button) => button.addEventListener("click", () => {
  if (!state.data) return;
  document.querySelectorAll(".filter").forEach((item) => item.classList.remove("active"));
  button.classList.add("active"); state.kind = button.dataset.kind; renderCatalog();
}));
byId("global-search").addEventListener("input", (event) => {
  state.query = event.target.value;
  if (state.data) renderCatalog();
});
document.addEventListener("keydown", (event) => {
  if (event.key === "/" && document.activeElement.tagName !== "INPUT") {
    event.preventDefault(); byId("global-search").focus();
  }
});
byId("detail-close").addEventListener("click", () => byId("detail-dialog").close());
fetch("/v1/discovery", { headers: { Accept: "application/json" } })
  .then((response) => { if (!response.ok) throw new Error(`HTTP ${response.status}`); return response.json(); })
  .then((data) => { state.data = data; render(); })
  .catch(() => { byId("fatal-error").hidden = false; byId("generated-at").textContent = "API unavailable"; });
