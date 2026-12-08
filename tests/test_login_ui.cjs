const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");
const source = fs.readFileSync(path.join(__dirname, "../reports/dashboard_assets/login.js"), "utf8");

function setup(fetch) {
  let submit;
  const navigations = [];
  const elements = {
    "login-form": { addEventListener: (_, handler) => { submit = handler; } },
    "sign-in": { disabled: false, textContent: "Sign in" },
    "login-status": { textContent: "" },
    email: { value: "lrojas@irtaero.com" },
    password: { value: "separate-dashboard-password" },
  };
  vm.runInNewContext(source, { document: { getElementById: (id) => elements[id] }, fetch, window: { location: { assign: (url) => navigations.push(url) } } });
  return { elements, navigations, submit: () => submit({ preventDefault() {} }) };
}

test("successful password login uses POST and clears the password", async () => {
  let request;
  const fixture = setup(async (url, options) => { request = { url, options }; return { ok: true, json: async () => ({ signed_in: true }) }; });
  await fixture.submit();
  assert.equal(request.url, "/auth/login");
  assert.equal(request.options.method, "POST");
  assert.equal(JSON.parse(request.options.body).email, "lrojas@irtaero.com");
  assert.equal(fixture.elements.password.value, "");
  assert.deepEqual(fixture.navigations, ["/reports/dashboard"]);
});

test("wrong password reports an error and permits another attempt", async () => {
  const fixture = setup(async () => ({ ok: false, json: async () => ({ message: "Incorrect credentials." }) }));
  await fixture.submit();
  assert.equal(fixture.elements["login-status"].textContent, "Incorrect credentials.");
  assert.equal(fixture.elements["sign-in"].disabled, false);
  assert.deepEqual(fixture.navigations, []);
});

test("network failure restores the sign-in button", async () => {
  const fixture = setup(async () => { throw new Error("Network unavailable"); });
  await fixture.submit();
  assert.equal(fixture.elements["sign-in"].disabled, false);
  assert.deepEqual(fixture.navigations, []);
});
