"use strict";

const reportTypes = [
  { id: "sales-workbook", name: "Revenue summary by part family & detail", description: "Summarizes parts and sales by part family, with invoice details in separate tab(s) for selected customer(s)." },
  { id: "invoice-lines", name: "Revenue detail", description: "Lists individual invoice sales lines with dates, purchase orders, work orders, part numbers, quantities and amounts." },
  { id: "family-summary", name: "Revenue summary by part family", description: "Totals quantities and sales by part family, keeping each customer separate when All customers is selected." },
  { id: "family-detail", name: "Revenue detail by part family", description: "Lists individual invoice sales lines with their part families, sorted by customer, family and invoice date." },
  { id: "comparison", name: "Compare two periods", description: "Compares parts and sales by part family across two years, months or quarters, including dollar and percentage changes." },
  { id: "batch-comparison", name: "Annual comparison · customer workbook", description: "Compares two years for all configured customers, with a totals summary tab and a comparison tab per customer." },
];
const $ = (id) => document.getElementById(id);
const state = { report: "sales-workbook", companiesReady: false, customersReady: false, busy: false, loading: false, customerController: null, companyController: null };
const monthNames = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];
const today = new Date();
let signOutCsrfToken = "";

async function loadIdentity() {
  try {
    const response = await fetch("/auth/me");
    if (response.status === 401) { window.location.assign("/login"); return; }
    if (!response.ok) return;
    const user = await response.json();
    $("signed-in-user").textContent = user.email;
    $("signed-in-user").hidden = false;
    $("sign-out").hidden = false;
    signOutCsrfToken = user.csrf_token;
  } catch (_) { /* Report requests still enforce authentication independently. */ }
}

$("sign-out").addEventListener("click", async () => {
  $("sign-out").disabled = true;
  try {
    const response = await fetch("/auth/logout", { method: "POST", headers: { "X-CSRF-Token": signOutCsrfToken } });
    if (!response.ok) throw new Error("Could not sign out. Please try again.");
    window.location.assign("/login");
  } catch (error) { showError(error); $("sign-out").disabled = false; }
});

for (const report of reportTypes) {
  const label = document.createElement("label");
  label.className = "report-option";
  const radio = document.createElement("input");
  radio.type = "radio";
  radio.name = "report";
  radio.value = report.id;
  radio.checked = report.id === state.report;
  const title = document.createElement("span");
  title.className = "report-title";
  title.textContent = report.name;
  const description = document.createElement("span");
  description.className = "report-description";
  description.textContent = report.description;
  label.append(radio, title, description);
  $("report-options").append(label);
}
for (const side of ["a", "b"]) {
  $("year-" + side).value = today.getFullYear() - (side === "b" ? 1 : 0);
  monthNames.forEach((name, index) => $("month-" + side).add(new Option(name, index + 1)));
  ["Q1 · Jan–Mar", "Q2 · Apr–Jun", "Q3 · Jul–Sep", "Q4 · Oct–Dec"].forEach((name, index) => $("quarter-" + side).add(new Option(name, index + 1)));
  $("month-" + side).value = today.getMonth() + 1;
  $("quarter-" + side).value = Math.floor(today.getMonth() / 3) + 1;
}

function setStatus(message = "", type = "") {
  $("status").textContent = message;
  $("status").className = "status " + type;
  $("reconnect").hidden = true;
}
function periodLabel(side) {
  const year = $("year-" + side).value;
  if ($("period").value === "month") return monthNames[Number($("month-" + side).value) - 1] + " " + year;
  if ($("period").value === "quarter") return "Q" + $("quarter-" + side).value + " " + year;
  return year;
}
function update() {
  const batch = state.report === "batch-comparison";
  const comparing = batch || state.report === "comparison";
  if (batch) $("period").value = "year";
  $("period").disabled = batch || state.busy;
  $("company").disabled = !state.companiesReady || state.busy;
  $("reload").disabled = state.loading || state.busy;
  $("customer").disabled = batch || !state.customersReady || state.busy;
  $("customer-hint").textContent = batch
    ? "Uses only customers enabled for batch reports; the customer filter does not apply."
    : comparing ? "All customers combines sales by item family in one comparison sheet."
    : "All customers includes inactive customers with historical invoices.";
  $("period-b").hidden = !comparing;
  $("period-b").disabled = !comparing || state.busy;
  $("period-a").disabled = state.busy;
  $("legend-a").textContent = comparing ? "Period A" : "Reporting period";
  $("comparison-hint").hidden = !comparing;
  document.querySelectorAll(".month-field").forEach((el) => { el.hidden = $("period").value !== "month"; });
  document.querySelectorAll(".quarter-field").forEach((el) => { el.hidden = $("period").value !== "quarter"; });
  document.querySelectorAll('input[name="report"]').forEach((el) => { el.disabled = state.busy; });
  const customerName = batch ? "Configured batch customers" : $("customer").selectedOptions[0]?.textContent || "All customers";
  const reportName = reportTypes.find((report) => report.id === state.report).name;
  $("selection-summary").textContent = `${reportName}\n${customerName} · ${periodLabel("a")}${comparing ? " vs " + periodLabel("b") : ""}`;
  $("download").disabled = state.busy || !state.companiesReady || !$("company").value || (!batch && !state.customersReady);
  $("download").textContent = state.busy ? "Preparing your workbook…" : "Download Excel";
  $("report-form").setAttribute("aria-busy", String(state.busy));
}
function buildDownloadUrl() {
  const batch = state.report === "batch-comparison";
  const comparing = batch || state.report === "comparison";
  const period = batch ? "year" : $("period").value;
  const params = new URLSearchParams({ realmId: $("company").value, report: state.report, period, year: $("year-a").value });
  if (!batch && $("customer").value) params.set("customer_id", $("customer").value);
  if (period !== "year") params.set(period, $(period + "-a").value);
  if (comparing) {
    params.set("year_b", $("year-b").value);
    if (period !== "year") params.set(period + "_b", $(period + "-b").value);
  }
  return "/reports/dashboard/download?" + params;
}
async function checkedFetch(url, options) {
  const response = await fetch(url, options);
  if (!response.ok) {
    let data = {};
    try { data = await response.json(); } catch (_) { /* A proxy may return HTML. */ }
    if (response.status === 401 && data.error === "sign_in_required") {
      window.location.assign("/login");
      const error = new Error("Your session expired. Please sign in again.");
      error.signInRequired = true;
      throw error;
    }
    const messages = {
      no_customers_configured: "No customers are configured for batch reports for this company.",
      reconnect_required: "Reconnect this company to QuickBooks before continuing.",
      auth_failed: "QuickBooks authorization failed. Please try again.",
      batch_failed: "No batch worksheets could be generated. Please try again.",
    };
    const message = messages[data.error] || (typeof data.detail === "string" ? data.detail : data.message) || "The request failed. Please try again.";
    const error = new Error(message);
    error.status = response.status;
    throw error;
  }
  return response;
}
function showError(error) {
  setStatus(error.message || "Could not reach the report service. Please try again.", "error");
  $("reconnect").hidden = error.status !== 401;
}
async function loadCustomers() {
  state.customerController?.abort();
  const controller = new AbortController();
  state.customerController = controller;
  state.customersReady = false;
  $("customer").replaceChildren(new Option("All customers", ""));
  if (!$("company").value) { update(); return; }
  setStatus("Loading customers…");
  update();
  try {
    const response = await checkedFetch("/reports/dashboard/customers?" + new URLSearchParams({ realmId: $("company").value }), { signal: controller.signal });
    const data = await response.json();
    if (controller.signal.aborted) return;
    for (const customer of data.customers) $("customer").add(new Option(customer.name + (customer.active ? "" : " (inactive)"), customer.id));
    state.customersReady = true;
    setStatus();
  } catch (error) { if (error.name !== "AbortError") showError(error); }
  finally { if (state.customerController === controller) update(); }
}
async function loadCompanies() {
  state.companyController?.abort();
  state.customerController?.abort();
  const controller = new AbortController();
  state.companyController = controller;
  const previous = $("company").value || new URLSearchParams(location.search).get("realmId");
  state.loading = true;
  state.companiesReady = false;
  state.customersReady = false;
  $("company").replaceChildren(new Option("Loading connected companies…", ""));
  $("customer").replaceChildren(new Option("All customers", ""));
  update();
  setStatus("Loading connected companies…");
  try {
    const response = await checkedFetch("/reports/dashboard/companies", { signal: controller.signal });
    const data = await response.json();
    if (controller.signal.aborted) return;
    $("company").replaceChildren();
    if (!data.companies.length) {
      $("company").add(new Option("No connected companies", ""));
      setStatus("Connect your company to QuickBooks to create reports.");
      $("reconnect").hidden = false;
      return;
    }
    const company = data.companies.find((company) => company.id === previous) || data.companies[0];
    $("company").add(new Option("International Repair Technologies LLC", company.id));
    state.companiesReady = true;
    await loadCustomers();
  } catch (error) {
    if (error.name !== "AbortError") {
      $("company").replaceChildren(new Option("Companies unavailable", ""));
      showError(error);
    }
  } finally { if (state.companyController === controller) { state.loading = false; update(); } }
}

$("report-form").addEventListener("change", (event) => {
  if (event.target.name === "report") state.report = event.target.value;
  update();
});
$("report-form").addEventListener("input", update);
$("company").addEventListener("change", loadCustomers);
$("reload").addEventListener("click", loadCompanies);
$("report-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  if (state.busy || $("download").disabled) return;
  const comparing = ["comparison", "batch-comparison"].includes(state.report);
  if (comparing && periodLabel("a") === periodLabel("b")) {
    setStatus("Choose two different periods to compare.", "error");
    $("year-b").focus();
    return;
  }
  const url = buildDownloadUrl();
  state.busy = true;
  update();
  setStatus("Preparing your Excel workbook. Larger reports may take several minutes.");
  try {
    const response = await checkedFetch(url);
    if (!response.headers.get("Content-Type")?.includes("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")) throw new Error("The service did not return an Excel workbook. Please try again.");
    const blob = await response.blob();
    const objectUrl = URL.createObjectURL(blob);
    const filename = /filename="?([^";]+)"?/.exec(response.headers.get("Content-Disposition") || "")?.[1] || "sales-report.xlsx";
    const link = document.createElement("a");
    link.href = objectUrl;
    link.download = filename;
    document.body.append(link);
    link.click();
    link.remove();
    setTimeout(() => URL.revokeObjectURL(objectUrl), 60000);
    setStatus("Your workbook is ready and the download has started." + (state.report === "batch-comparison" ? " Check the Errors sheet, if present, for customers that could not be processed." : ""), "success");
  } catch (error) { showError(error); }
  finally { state.busy = false; update(); }
});

const periodPaths = { year: "/year/{year}", month: "/month/{year}/{month}", quarter: "/quarter/{year}/{quarter}" };
const periodFilters = { year: "Customer / All customers; year", month: "Customer / All customers; year; month (1–12)", quarter: "Customer / All customers; year; quarter (1–4)" };
const referenceGroups = [
  ["", "Exports individual invoice sales lines without item-family classification.", "JSON (default) / CSV"],
  ["/grouped", "Totals units and sales by item family, separately for each customer when all customers are selected.", "CSV"],
  ["/grouped-lines", "Exports individual invoice sales lines with item families, sorted by customer, family and date.", "CSV"],
  ["/excel", "Creates a workbook containing an item-family summary and invoice detail sheets for the selected customers.", "Excel (.xlsx)"],
];
function referenceRow(path, description, filters, format) {
  const tr = document.createElement("tr");
  [path, description, filters, format].forEach((text, index) => {
    const td = document.createElement("td");
    const content = index === 0 ? document.createElement("code") : document.createElement("span");
    content.textContent = text;
    td.append(content);
    tr.append(td);
  });
  $("endpoint-rows").append(tr);
}
referenceGroups.forEach(([prefix, description, format]) => {
  Object.entries(periodPaths).forEach(([period, path]) => referenceRow(prefix + path, description, periodFilters[period] + (prefix === "" ? "; format" : ""), format));
});
referenceRow("/compare/year/{year_a}/vs/{year_b}", "Compares annual units and sales by item family, with dollar and percentage changes.", "Customer / All customers; year A; year B", "Excel (.xlsx)");
referenceRow("/compare/month/{year_a}/{month_a}/vs/{year_b}/{month_b}", "Compares units and sales by item family for any two selected months.", "Customer / All customers; year A + month A; year B + month B", "Excel (.xlsx)");
referenceRow("/compare/quarter/{year_a}/{quarter_a}/vs/{year_b}/{quarter_b}", "Compares units and sales by item family for any two selected quarters.", "Customer / All customers; year A + quarter A; year B + quarter B", "Excel (.xlsx)");
referenceRow("/compare/year/{year_a}/vs/{year_b}/batch", "Creates a two-year customer totals summary and individual comparison sheets for configured batch customers.", "Year A; year B; customers configured with include_in_batch_reports=true", "Excel (.xlsx)");
update();
loadIdentity();
loadCompanies();
