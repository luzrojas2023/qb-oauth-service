// DOM fixtures verify client logic without a browser or third-party dependencies.
const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const path = require("node:path");
const source = fs.readFileSync(path.join(__dirname, "../reports/dashboard_assets/dashboard.js"), "utf8");

async function setup() {
  const elements = [];
  const downloads = [];
  const navigations = [];
  class Element {
    constructor(tag = "div") { this.tag = tag; this.children = []; this.options = []; this.listeners = {}; this._value = ""; this.disabled = false; elements.push(this); }
    get value() { return this._value; }
    set value(value) { this._value = String(value); }
    get selectedOptions() { return this.options.filter((option) => option.value === this.value); }
    add(option) { this.options.push(option); if (this.options.length === 1) this.value = option.value; }
    append(...children) { this.children.push(...children); }
    replaceChildren(...children) { this.children = []; this.options = []; this.value = ""; children.forEach((child) => this.add(child)); }
    addEventListener(name, listener) { this.listeners[name] = listener; }
    setAttribute() {}
    focus() { this.focused = true; }
    click() { if (this.tag === "a") downloads.push(this.download); }
    remove() {}
  }
  const ids = Object.fromEntries([...fs.readFileSync(path.join(__dirname, "../reports/dashboard_assets/index.html"), "utf8").matchAll(/id="([^"]+)"/g)].map((match) => [match[1], new Element()]));
  ids.period.value = "year";
  for (const className of ["month-field", "quarter-field", "month-field", "quarter-field"]) { const el = new Element(); el.className = className; }
  const requests = [];
  class TestURL extends URL { static createObjectURL() { return "blob:fixture"; } static revokeObjectURL() {} }
  const context = vm.createContext({
    document: {
      getElementById: (id) => ids[id], createElement: (tag) => new Element(tag), body: new Element(),
      querySelectorAll: (selector) => selector.startsWith(".") ? elements.filter((el) => el.className === selector.slice(1)) : elements.filter((el) => el.name === "report"),
    },
    Option: class { constructor(text, value) { this.textContent = text; this.value = String(value); } },
    location: { search: "" }, window: { location: { assign: (url) => navigations.push(url) } }, URLSearchParams, URL: TestURL, AbortController, Date,
    setTimeout: () => {},
    fetch: async (url) => {
      requests.push(url);
      if (url === "/auth/me") return { ok: true, json: async () => ({ email: "lrojas@irtaero.com", csrf_token: "test-csrf" }) };
      if (url.includes("/companies")) return { ok: true, json: async () => ({ companies: [{ id: "123", name: "Test company" }] }) };
      if (url.includes("/customers")) return { ok: true, json: async () => ({ customers: [{ id: "10", name: "Air Sample", active: true }] }) };
      return { ok: true, headers: new Map([["Content-Type", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"], ["Content-Disposition", 'attachment; filename="sales.xlsx"']]), blob: async () => ({}) };
    },
  });
  vm.runInContext(source, context);
  await new Promise(setImmediate);
  function report(value) {
    ids["report-form"].listeners.change({ target: { name: "report", value } });
  }
  return { context, ids, report, requests, downloads, navigations };
}

test("initial company and customers load, all-customer URL omits the filter", async () => {
  const { context, ids } = await setup();
  assert.equal(ids.company.value, "123");
  assert.equal(ids.customer.options.length, 2);
  assert.equal(ids.download.disabled, false);
  assert.equal(ids["endpoint-rows"].children.length, 16);
  assert.equal(new URLSearchParams(context.buildDownloadUrl().split("?")[1]).has("customer_id"), false);
});

test("cross-year comparison includes independent month selectors", async () => {
  const { context, ids, report } = await setup();
  report("comparison");
  ids.period.value = "month";
  ids["year-a"].value = "2025";
  ids["month-a"].value = "2";
  ids["year-b"].value = "2024";
  ids["month-b"].value = "11";
  ids.customer.value = "10";
  context.update();
  const params = new URLSearchParams(context.buildDownloadUrl().split("?")[1]);
  assert.equal(ids["period-b"].hidden, false);
  assert.equal(params.get("year"), "2025");
  assert.equal(params.get("month"), "2");
  assert.equal(params.get("year_b"), "2024");
  assert.equal(params.get("month_b"), "11");
  assert.equal(params.get("customer_id"), "10");
});

test("batch selection uses years and ignores a previously selected customer", async () => {
  const { context, ids, report } = await setup();
  ids.period.value = "quarter";
  ids.customer.value = "10";
  report("batch-comparison");
  const params = new URLSearchParams(context.buildDownloadUrl().split("?")[1]);
  assert.equal(ids.period.value, "year");
  assert.equal(ids.period.disabled, true);
  assert.equal(ids.customer.disabled, true);
  assert.equal(params.has("customer_id"), false);
  assert.equal(params.has("quarter"), false);
  assert.match(ids["selection-summary"].textContent, /Configured batch customers/);
});

test("successful submission starts a named download and restores the controls", async () => {
  const { ids, requests, downloads } = await setup();
  await ids["report-form"].listeners.submit({ preventDefault() {} });
  assert.match(requests.at(-1), /\/download\?/);
  assert.deepEqual(downloads, ["sales.xlsx"]);
  assert.equal(ids.download.disabled, false);
  assert.match(ids.status.textContent, /download has started/);
});

test("identical periods and failed downloads do not trigger files", async () => {
  const { context, ids, report, downloads } = await setup();
  report("comparison");
  ids["year-b"].value = ids["year-a"].value;
  await ids["report-form"].listeners.submit({ preventDefault() {} });
  assert.match(ids.status.textContent, /two different periods/);
  assert.equal(downloads.length, 0);
  report("invoice-lines");
  context.fetch = async () => ({ ok: false, status: 401, json: async () => ({ error: "reconnect_required" }) });
  await ids["report-form"].listeners.submit({ preventDefault() {} });
  assert.equal(ids.reconnect.hidden, false);
  assert.equal(ids.download.disabled, false);
  assert.equal(downloads.length, 0);
});

test("an expired dashboard session returns to login without downloading", async () => {
  const { context, ids, downloads, navigations } = await setup();
  context.fetch = async () => ({ ok: false, status: 401, json: async () => ({ error: "sign_in_required" }) });
  await ids["report-form"].listeners.submit({ preventDefault() {} });
  assert.deepEqual(navigations, ["/login"]);
  assert.equal(downloads.length, 0);
  assert.equal(ids.reconnect.hidden, true);
});

test("sign out sends the session CSRF token and returns to login", async () => {
  const { context, ids, navigations } = await setup();
  let logout;
  context.fetch = async (url, options) => { logout = { url, options }; return { ok: true }; };
  await ids["sign-out"].listeners.click();
  assert.equal(logout.url, "/auth/logout");
  assert.equal(logout.options.method, "POST");
  assert.equal(logout.options.headers["X-CSRF-Token"], "test-csrf");
  assert.deepEqual(navigations, ["/login"]);
});
