# qb-oauth-service

QuickBooks OAuth service and invoice reports built with FastAPI.

The report center requires separate Supabase email/password accounts for **lrojas@irtaero.com** and **crivera@irtaero.com**. Microsoft sign-in and MFA are not required by this application. Supabase handles password storage and verification; the app never saves passwords. There is no public signup page.

Before the first sign-in:

1. In the existing Supabase project `gwsubonnchzdozchxive`, open **Authentication → Users → Add user → Create new user**. Create the two email accounts above with dashboard-specific passwords and confirmed email addresses. Set passwords directly in Supabase; do not put them in source code or environment variables. If either account already exists in this project's Authentication users, use its existing dashboard password or reset it there.
2. In Supabase's **API Keys** settings, copy a publishable key (or the legacy `anon` key). The application does not need a secret/service-role key.
3. Add the three settings from [.env.example](.env.example) to the existing local `.env` and to the hosting service's environment:

   | Setting | Value |
   | --- | --- |
   | `SUPABASE_URL` | `https://gwsubonnchzdozchxive.supabase.co` |
   | `SUPABASE_PUBLISHABLE_KEY` | The project's publishable or legacy anon key |
   | `DASHBOARD_BASE_URL` | The production HTTPS origin, without a path or trailing slash; locally use `http://127.0.0.1:8000` |

4. If this Supabase project is dedicated to the report center, disable **Allow new users to sign up** in its Authentication settings. The application's two-address allowlist applies independently of that project setting.
5. Restart the local service after changing `.env`. After manually deploying production, open `/reports/dashboard` and sign in. In a signed-out/private browser window, verify that the dashboard redirects to `/login` and report/download URLs return `401` rather than financial data.

Authentication settings are required: without them the sign-in page explains that setup is needed, and data endpoints remain blocked. `/health` and `/db-health` stay public. Use `/db-health` for the existing keep-awake cron: every request reaches the application and runs `select 1` against the database. It returns only `{"ok": 1}` on success or `{"ok": false}` with status `503` on failure, with caching disabled. No login or API key is needed for either health endpoint. All original report endpoints, downloads, customer/company lists, QuickBooks connection pages, and API documentation require sign-in. The AvSight invoice integration can continue using its existing `x-api-key: APP_API_KEY` header on `/updates/invoices/...`; this key does not grant access to reports. The invoice lookup GET now requires a signed-in session or this service key as well.

Sessions last up to one hour and use HttpOnly cookies, with Secure cookies on production HTTPS. Sign out clears browser credentials and requests Supabase local-session logout. A short-lived access token can remain valid until expiry under Supabase's token/session model. Authorization is checked with Supabase on every protected request; provider outages block data access. Password attempts are rate-limited locally and by Supabase. No extra Python packages are needed for authentication.

Supabase setup references: [password authentication](https://supabase.com/docs/guides/auth/passwords), [API keys](https://supabase.com/docs/guides/api/api-keys), and [session behavior](https://supabase.com/docs/guides/auth/sessions).

Run the service with the existing environment configuration:

```sh
.venv/bin/uvicorn main:app --reload
```

Open <http://127.0.0.1:8000/reports/dashboard>. The same path works on the deployed service after deploying these changes. An optional `?realmId=123` selects that connected company on load.

The dashboard loads connected company IDs from `qbo_tokens` and all QuickBooks customers, including inactive customers for historical reporting. Choose a report, Customer / All customers, and a calendar year, month or quarter. Comparisons provide independent Period A and Period B selectors, including different years. Download Excel starts a browser download to the user's configured location, usually Downloads; browsers control the final destination.

Available dashboard reports:

| Report | What it does | Filters |
| --- | --- | --- |
| Revenue summary by part family & detail | Summarizes parts and sales by part family, with invoice details in separate tab(s) for selected customer(s). | Company; Customer / All customers; year, month or quarter |
| Revenue detail | Lists individual invoice sales lines with dates, purchase orders, work orders, part numbers, quantities and amounts. | Company; Customer / All customers; year, month or quarter |
| Revenue summary by part family | Totals quantities and sales by part family, keeping each customer separate when All customers is selected. | Company; Customer / All customers; year, month or quarter |
| Revenue detail by part family | Lists individual invoice sales lines with their part families, sorted by customer, family and invoice date. | Company; Customer / All customers; year, month or quarter |
| Compare two periods | Compares parts and sales by part family across two years, months or quarters, including dollar and percentage changes. | Company; Customer / All customers; year A and year B, or year + month for each period, or year + quarter for each period |
| Annual comparison · customer workbook | Compares two years for all configured customers, with a totals summary tab and a comparison tab per customer. | Company; year A; year B; customer selection comes from `qb_customer.include_in_batch_reports=true` |

All dashboard downloads are real `.xlsx` workbooks. Standard comparisons combine all customers by item family when no customer is selected; the batch workbook includes only configured batch customers. Differences are A minus B, percentage differences use B as the baseline, and percentage changes are blank when baseline sales are zero. Identical comparison periods are rejected. Only comparisons of the same period type are supported by the original reports.

The page's **Report endpoint reference** describes all 16 original endpoints in `reports/invoice_lines.py`, with their filters and formats. Each endpoint uses GET, requires the company query parameter `realmId`, and has the prefix `/reports/invoice_lines`:

| Endpoint suffix | Description | Period filters | Existing format |
| --- | --- | --- | --- |
| `/year/{year}` | Exports individual invoice sales lines. | Year | JSON (default), CSV |
| `/month/{year}/{month}` | Exports individual invoice sales lines for one month. | Year; month 1–12 | JSON (default), CSV |
| `/quarter/{year}/{quarter}` | Exports individual invoice sales lines for one quarter. | Year; quarter 1–4 | JSON (default), CSV |
| `/grouped/year/{year}` | Totals units and sales by item family for one year. | Year | CSV |
| `/grouped/month/{year}/{month}` | Totals units and sales by item family for one month. | Year; month | CSV |
| `/grouped/quarter/{year}/{quarter}` | Totals units and sales by item family for one quarter. | Year; quarter | CSV |
| `/grouped-lines/year/{year}` | Lists invoice lines with their item families for one year. | Year | CSV |
| `/grouped-lines/month/{year}/{month}` | Lists invoice lines with their item families for one month. | Year; month | CSV |
| `/grouped-lines/quarter/{year}/{quarter}` | Lists invoice lines with their item families for one quarter. | Year; quarter | CSV |
| `/excel/year/{year}` | Creates a yearly family summary and invoice detail workbook. | Year | Excel |
| `/excel/month/{year}/{month}` | Creates a monthly family summary and invoice detail workbook. | Year; month | Excel |
| `/excel/quarter/{year}/{quarter}` | Creates a quarterly family summary and invoice detail workbook. | Year; quarter | Excel |
| `/compare/year/{year_a}/vs/{year_b}` | Compares two years of units and sales by family. | Year A; year B | Excel |
| `/compare/month/{year_a}/{month_a}/vs/{year_b}/{month_b}` | Compares any two months of units and sales by family. | Year A; month A; year B; month B | Excel |
| `/compare/quarter/{year_a}/{quarter_a}/vs/{year_b}/{quarter_b}` | Compares any two quarters of units and sales by family. | Year A; quarter A; year B; quarter B | Excel |
| `/compare/year/{year_a}/vs/{year_b}/batch` | Creates a customer summary and separate annual comparison sheets for configured batch customers. | Year A; year B | Excel |

All original endpoints except batch accept optional `customer_id`; omit it for All customers rather than passing an empty string. The first three also accept `format=json` or `format=csv`. All reports exclude zero-amount lines and non-sales-item lines. Dates follow invoice transaction dates rather than payment dates.

The dashboard uses `/reports/dashboard/download` to adapt line detail and family reports to Excel without changing the original CSV/JSON endpoints. It reuses the existing Excel generators for summary/detail, comparisons, and batch reports. Batch reports can contain an `Errors` sheet when individual customer generation fails.

Review findings in the original exports: raw CSV and family-detail CSV writers use several display headers that do not match the flattened row keys, leaving fields such as invoice number/date or family blank. The dashboard's new Excel adapters map those fields explicitly; the legacy CSV endpoints are unchanged. Summary/detail Excel exports previously grouped customers by sanitized sheet names, potentially combining different customers; those exports now group by customer ID before assigning unique sheet names.

Verification uses mocked QuickBooks/database reads and does not require live financial data:

```sh
.venv/bin/python -m unittest discover -s tests -v
node --check reports/dashboard_assets/dashboard.js
node --check reports/dashboard_assets/login.js
node --test tests/*.cjs
```
