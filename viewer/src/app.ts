interface Counters {
  requests: number;
  misses: number;
  origin_work: number;
  served_bytes: number;
  requested_bytes: number;
  freshness_violations: number;
  allocations: number;
}
interface Report {
  schema: number;
  name: string;
  policy: string;
  bytes_per_tenant: number;
  totals: Counters;
  tenants: Record<string, Counters>;
  p95_ns: number;
  p99_ns: number;
  origin_work_saved: number;
  jain_byte_hit: number | null;
}
interface Spread {
  min: number;
  median: number;
  max: number;
}
interface Repetition {
  name: string;
  policy: string;
  trials: number;
  p99_ns: Spread;
}
interface Audit {
  at: number;
  kind: string;
  generation: number;
  key: string | null;
  version: { epoch: number; revision: number } | null;
}
interface Ops {
  tenant: string;
  cache: { resident: number; charged_bytes: number; fenced: number };
  work: { active: number; in_system: number; origin_calls: number; queued_deadline: number };
  queue_limit: number;
  workers: number;
  audit: Audit[];
}

const names: Record<string, string> = {
  lru: "LRU", lfu: "LFU", window: "Window", cost_baseline: "Cost baseline", cost_aware: "Cost aware"
};
const workloads: Record<string, string> = {
  "expensive-scan": "Expensive objects and scans",
  "large-obsolete": "Large objects and working-set shifts",
  "wikimedia-popularity": "Wikimedia popularity",
  "twitter-chronological": "Twitter cache reads",
  "wikimedia-cdn": "Wikimedia CDN text",
  "meta-cdn": "Meta CDN objects"
};
const requiredCounters = ["requests", "misses", "origin_work", "served_bytes", "requested_bytes",
  "freshness_violations", "allocations"] as const;
let reports: Report[] = [];
let repetitions: Repetition[] = [];
let selected = "cost_aware";
let source = "";
let operations: Ops | undefined;

function byId<T extends HTMLElement>(id: string): T {
  const node = document.getElementById(id);
  if (!node) throw new Error("Missing control " + id);
  return node as T;
}
function element<K extends keyof HTMLElementTagNameMap>(tag: K, value = "", className = "") {
  const node = document.createElement(tag);
  node.textContent = value;
  node.className = className;
  return node;
}
const object = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);
const count = (value: unknown): value is number =>
  typeof value === "number" && Number.isFinite(value) && value >= 0;
const counters = (value: unknown): value is Counters =>
  object(value) && requiredCounters.every(key => count(value[key]));
const report = (value: unknown): value is Report =>
  object(value) && value.schema === 1 && typeof value.name === "string" && value.name.length <= 128 &&
  typeof value.policy === "string" && Object.hasOwn(names, value.policy) &&
  count(value.bytes_per_tenant) && counters(value.totals) && object(value.tenants) &&
  Object.values(value.tenants).every(counters) && Object.keys(value.tenants).length <= 64 &&
  count(value.p95_ns) && count(value.p99_ns) && count(value.origin_work_saved) &&
  (value.jain_byte_hit === null || count(value.jain_byte_hit));
const repeated = (value: unknown): value is Repetition =>
  object(value) && typeof value.name === "string" && typeof value.policy === "string" &&
  count(value.trials) && object(value.p99_ns) && count(value.p99_ns.min) &&
  count(value.p99_ns.median) && count(value.p99_ns.max);
const event = (value: unknown): value is Audit =>
  object(value) && count(value.at) && count(value.generation) &&
  typeof value.kind === "string" && value.kind.length < 80 && (value.key === null || typeof value.key === "string") &&
  (value.version === null || (object(value.version) && count(value.version.epoch) && count(value.version.revision)));
function ops(value: unknown): value is Ops {
  return object(value) && typeof value.tenant === "string" && object(value.work) && object(value.cache) &&
    count(value.queue_limit) && count(value.workers) &&
    ["resident", "charged_bytes", "fenced"].every(key => object(value.cache) && count(value.cache[key])) &&
    ["active", "in_system", "origin_calls", "queued_deadline"].every(key => object(value.work) && count(value.work[key])) &&
    Array.isArray(value.audit) && value.audit.length <= 256 && value.audit.every(event);
}

const number = (value: number) => new Intl.NumberFormat().format(value);
const pct = (top: number, bottom: number) => bottom ? (100 * top / bottom).toFixed(1) + "%" : "n/a";
const time = (ns: number) => ns >= 1000 ? (ns / 1000).toFixed(1) + " µs" : number(ns) + " ns";
const label = (policy: string) => names[policy] ?? policy;
const pretty = (value: string) => value.replaceAll("_", " ");

function notice(message: string, failed = false) {
  const status = byId("status");
  status.textContent = message;
  status.classList.toggle("error", failed);
  status.hidden = !message;
}

function show(section: "replay" | "audit") {
  for (const name of ["replay", "audit"]) {
    const active = name === section;
    byId(name).hidden = !active;
    const button = byId(name + "-tab");
    button.classList.toggle("active", active);
    button.setAttribute("aria-pressed", String(active));
  }
}

function metric(title: string, value: string, note: string, accent = false) {
  const card = element("div", "", "metric" + (accent ? " accent" : ""));
  card.append(element("p", title), element("strong", value), element("small", note));
  return card;
}
function bar(title: string, value: number, maximum: number, numberLabel: string, active = false) {
  const row = element("div", "", "bar-row" + (active ? " selected" : ""));
  const progress = element("progress");
  progress.max = Math.max(maximum, 1);
  progress.value = Math.min(value, progress.max);
  progress.setAttribute("aria-label", title + ": " + numberLabel);
  row.append(element("span", title), progress, element("strong", numberLabel));
  return row;
}

function paintReports() {
  const select = byId<HTMLSelectElement>("workload");
  const scoped = reports.filter(row => row.name === select.value);
  const current = scoped.find(row => row.policy === selected) ?? scoped[0];
  byId("workload-label").hidden = reports.length === 0;
  byId("dashboard").hidden = !current;
  byId("replay-empty").hidden = Boolean(current);
  if (!current) return;
  const best = [...scoped].sort((a, b) => a.totals.origin_work - b.totals.origin_work)[0];
  selected = current.policy;
  const total = current.totals;
  byId("metrics").replaceChildren(
    metric("Requests", number(total.requests), label(current.policy)),
    metric("Origin work saved", number(current.origin_work_saved), "Cost units vs. uncached", true),
    metric("Byte hit rate", pct(total.served_bytes, total.requested_bytes), number(total.served_bytes) + " bytes served"),
    metric("Freshness violations", number(total.freshness_violations), "Checked against trace timestamps", true)
  );
  const maximum = Math.max(...scoped.map(row => row.totals.origin_work));
  byId("bars").replaceChildren(...scoped.map(row =>
    bar(label(row.policy), row.totals.origin_work, maximum, number(row.totals.origin_work), row === current)));
  const timing = repetitions.find(row => row.name === current.name && row.policy === current.policy);
  const timingPanel = byId("timing");
  timingPanel.hidden = !timing;
  if (timing) {
    byId("timing-value").textContent = time(timing.p99_ns.median);
    byId("timing-range").textContent = time(timing.p99_ns.min) + " to " + time(timing.p99_ns.max);
    byId("timing-trials").textContent = number(timing.trials) + " cold-start trials · " + label(timing.policy);
  }
  byId("tenants").replaceChildren(...Object.entries(current.tenants).map(([tenant, row]) =>
    bar(tenant, row.requested_bytes ? row.served_bytes / row.requested_bytes : 0, 1,
      pct(row.served_bytes, row.requested_bytes), true)));
  byId("comparison-note").textContent = (best ? "Lowest origin work · " + label(best.policy) + " · " : "")
    + number(current.bytes_per_tenant) + " B per tenant" + (source ? " · " + source : "");

  byId("policies").replaceChildren(...scoped.map(row => {
    const tr = element("tr");
    tr.classList.toggle("selected", row === current);
    const policy = element("td");
    const choice = element("button", label(row.policy));
    choice.type = "button";
    choice.setAttribute("aria-pressed", String(row === current));
    choice.onclick = () => {
      selected = row.policy;
      paintReports();
      byId("policies").querySelector<HTMLButtonElement>('button[aria-pressed="true"]')?.focus();
    };
    policy.append(choice);
    tr.append(policy, ...[
      pct(row.totals.misses, row.totals.requests),
      pct(row.totals.served_bytes, row.totals.requested_bytes),
      number(row.totals.origin_work), time(row.p95_ns), time(row.p99_ns),
      (row.totals.allocations / Math.max(row.totals.requests, 1)).toFixed(2),
      row.jain_byte_hit === null ? "n/a" : row.jain_byte_hit.toFixed(3)
    ].map(value => element("td", value)));
    return tr;
  }));
}

function setReports(next: Report[], revision = "", timing: Repetition[] = []) {
  reports = next;
  repetitions = timing;
  source = revision.slice(0, 12);
  const select = byId<HTMLSelectElement>("workload");
  const choices = [...new Set(reports.map(row => row.name))];
  select.replaceChildren(...choices.map(name => new Option(workloads[name] ?? name, name)));
  paintReports();
  show("replay");
}
function paintOps() {
  const select = byId<HTMLSelectElement>("event-kind");
  const filter = select.value;
  const current = operations;
  byId("audit-empty").hidden = Boolean(current?.audit.length);
  byId("audit-table").hidden = !current?.audit.length;
  if (!current) return;
  const kinds = [...new Set(current.audit.map(item => item.kind))].sort();
  select.replaceChildren(new Option("All events", ""), ...kinds.map(kind => new Option(pretty(kind), kind)));
  if (kinds.includes(filter)) select.value = filter;
  byId("live-metrics").replaceChildren(
    metric("RAM charged", number(current.cache.charged_bytes) + " B", number(current.cache.resident) + " objects"),
    metric("Refresh work", current.work.in_system + " / " + current.queue_limit, current.work.active + " / " + current.workers + " origin workers"),
    metric("Origin calls", number(current.work.origin_calls), number(current.work.queued_deadline) + " queued deadlines"),
    metric("Fenced completions", number(current.cache.fenced), current.tenant, true)
  );
  byId("events").replaceChildren(...[...current.audit].reverse().filter(item => !select.value || item.kind === select.value).map(item => {
    const row = element("tr");
    row.dataset.kind = item.kind;
    row.append(...[number(item.at), pretty(item.kind), String(item.generation), item.key ?? "·",
      item.version ? item.version.epoch + "." + item.version.revision : "·"].map(value => element("td", value)));
    return row;
  }));
}
function useDocument(value: unknown) {
  if (report(value)) return setReports([value]);
  if (object(value) && value.schema === 1 && Array.isArray(value.comparison) &&
      value.comparison.length > 0 && value.comparison.length <= 256 && value.comparison.every(report)) {
    const timing = Array.isArray(value.repetitions) && value.repetitions.length <= 256
      ? value.repetitions.filter(repeated) : [];
    return setReports(value.comparison, typeof value.source === "string" ? value.source : "", timing);
  }
  if (object(value) && value.schema === 1 && object(value.race) && ops(value.race.stats)) {
    operations = value.race.stats;
    paintOps();
    show("audit");
    return;
  }
  throw new Error("Unrecognized evidence schema");
}
function tenantPath() {
  const name = byId<HTMLInputElement>("tenant").value;
  if (!/^[A-Za-z0-9-]{1,32}$/.test(name)) throw new Error("Invalid tenant name");
  return encodeURIComponent(name);
}
const hostedEvidence = document.documentElement.dataset.hostedEvidence === "true";
async function api(path: string, method = "GET"): Promise<unknown> {
  if (hostedEvidence) throw new Error("Hosted evidence is read-only; run the native service for operations.");
  const token = byId<HTMLInputElement>("token").value;
  const headers: HeadersInit = token ? { Authorization: "Bearer " + token } : {};
  const response = await fetch(path, { method, headers, cache: "no-store" });
  const payload: unknown = await response.json();
  if (!response.ok) throw new Error(object(payload) && typeof payload.message === "string" ? payload.message : "HTTP " + response.status);
  return payload;
}
async function refresh() {
  const received = await api("/api/ops/" + tenantPath());
  if (!ops(received)) throw new Error("Invalid operator response");
  operations = received;
  paintOps();
}
async function perform(action: () => Promise<void>) {
  try { await action(); } catch (error) { notice(String(error), true); }
}
byId("replay-tab").onclick = () => show("replay");
byId("audit-tab").onclick = () => show("audit");
byId("workload").onchange = paintReports;
byId("event-kind").onchange = paintOps;
byId<HTMLInputElement>("files").onchange = () => {
  void perform(async () => {
    const input = byId<HTMLInputElement>("files");
    for (const file of input.files ?? []) {
      if (file.size > 16 * 1024 * 1024) throw new Error("Evidence exceeds 16 MiB");
      useDocument(JSON.parse(await file.text()));
      notice("Loaded " + file.name);
    }
    input.value = "";
  });
};
byId<HTMLFormElement>("operator").onsubmit = event => {
  event.preventDefault();
  void perform(async () => { await refresh(); notice("Operator ledger updated"); });
};
byId("reconcile").onclick = () => {
  void perform(async () => {
    await api("/api/ops/" + tenantPath() + "/reconcile", "POST");
    await refresh();
    notice("Reconciliation completed");
  });
};
byId<HTMLFormElement>("purge").onsubmit = event => {
  event.preventDefault();
  void perform(async () => {
    const key = byId<HTMLInputElement>("key").value;
    const receipt = await api("/api/cache/" + tenantPath() + "/" + encodeURIComponent(key), "DELETE");
    await refresh();
    notice("Purged " + key + (object(receipt) && count(receipt.generation) ? " at generation " + receipt.generation : ""));
  });
};
if (hostedEvidence) {
  byId("operator").remove();
  byId("purge").remove();
  byId("audit-empty").textContent = "Open a saved synthetic audit ledger; no service is connected.";
}
show("replay");
void fetch(new URL("sample.json", document.baseURI), { cache: "no-store" }).then(async response => {
  if (response.ok && !reports.length) useDocument(await response.json());
}).catch(() => undefined);

export {};
