"""Exercise real report generation with mocked QuickBooks and database reads."""

import asyncio
import io
import json
import re
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import MagicMock, patch
from urllib.parse import urlencode

from fastapi import FastAPI
from openpyxl import load_workbook

from reports import dashboard, invoice_lines


def invoice(customer_id="10", name="Air Sample", amount=100):
    return {
        "Id": "1", "DocNumber": "INV-001", "TxnDate": "2025-02-12",
        "CustomerRef": {"value": customer_id, "name": name},
        "CustomField": [{"Name": "P.O. Number", "StringValue": "PO-123"}],
        "Line": [
            {"Id": "1", "DetailType": "SalesItemLineDetail", "Amount": amount,
             "Description": "IRT WO#: WO-456", "SalesItemLineDetail": {
                 "ItemRef": {"value": "42", "name": "Part-42"}, "Qty": 2, "UnitPrice": amount / 2}},
            {"DetailType": "SalesItemLineDetail", "Amount": 0, "SalesItemLineDetail": {}},
            {"DetailType": "SubTotalLineDetail", "Amount": amount},
        ],
    }


async def asgi_get(app, path, params, *, headers=(), method="GET", body=b"", scheme="http", raw_headers=False):
    messages = []
    sent = False

    async def receive():
        nonlocal sent
        if not sent:
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        await asyncio.Event().wait()

    async def send(message):
        messages.append(message)

    await app({
        "type": "http", "asgi": {"version": "3.0", "spec_version": "2.4"},
        "method": method, "scheme": scheme, "path": path,
        "raw_path": path.encode(), "root_path": "", "query_string": urlencode(params).encode(),
        "headers": list(headers), "server": ("testserver", 80), "client": ("127.0.0.1", 1),
        "http_version": "1.1",
    }, receive, send)
    start = next(message for message in messages if message["type"] == "http.response.start")
    body = b"".join(message.get("body", b"") for message in messages if message["type"] == "http.response.body")
    return start["status"], start["headers"] if raw_headers else dict(start["headers"]), body


class DashboardTests(unittest.TestCase):
    def setUp(self):
        self.app = FastAPI()
        self.app.include_router(dashboard.router)
        self.app.state.get_valid_access_token = MagicMock(return_value="mock-access-token")
        self.app.state.qbo_api_base = "https://quickbooks.example"
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.query = self.stack.enter_context(patch.object(invoice_lines, "qbo_query_all", side_effect=self.fetch_invoices))
        self.stack.enter_context(patch.object(invoice_lines, "attach_family_codes", side_effect=lambda request, rows: [dict(row, FamilyCode="FAMILY-1") for row in rows]))
        self.stack.enter_context(patch.object(invoice_lines, "get_batch_customers", return_value=[{
            "quickbooks_customer_id": "10", "qb_customer_name": "Air Sample", "avsight_customer_name": "Air Sample", "active": True,
        }]))

    def fetch_invoices(self, realm, query, token, base):
        amount = 100 if "2025" in query else 50
        return [invoice(amount=amount), invoice("20", "Other Air", amount=amount * 2)]

    def get(self, path="/reports/dashboard/download", **params):
        return asyncio.run(asgi_get(self.app, path, params))

    def workbook(self, **params):
        status, headers, body = self.get(realmId="123", year=2025, **params)
        self.assertEqual(status, 200, body[:500])
        self.assertEqual(headers[b"content-type"].decode(), dashboard.EXCEL_TYPE)
        self.assertIn(b".xlsx", headers[b"content-disposition"])
        return load_workbook(io.BytesIO(body))

    def test_all_sixteen_report_period_combinations_return_excel(self):
        for report in ("invoice-lines", "family-summary", "family-detail", "sales-workbook", "comparison"):
            for period in ("year", "month", "quarter"):
                with self.subTest(report=report, period=period):
                    wb = self.workbook(report=report, period=period, month=2, quarter=1, year_b=2024, month_b=11, quarter_b=4)
                    self.assertGreaterEqual(len(wb.sheetnames), 1)
        wb = self.workbook(report="batch-comparison", year_b=2024)
        self.assertEqual(wb.sheetnames, ["Summary", "Air Sample"])

    def test_all_customers_and_single_customer_have_correct_values(self):
        wb = self.workbook(report="invoice-lines")
        rows = list(wb.active.values)
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0][:3], ("Invoice #", "Invc Date", "Customer"))
        self.assertEqual(rows[1][:3], ("INV-001", "2025-02-12", "Air Sample"))
        self.assertEqual(rows[1][3], "PO-123")
        self.assertNotIn("CustomerRef", self.query.call_args.args[1])
        wb = self.workbook(report="invoice-lines", customer_id="10")
        rows = list(wb.active.values)
        self.assertEqual(len(rows), 2)
        self.assertNotIn("Customer", rows[0])
        self.assertIn("CustomerRef = '10'", self.query.call_args.args[1])

    def test_family_summary_keeps_customers_separate(self):
        wb = self.workbook(report="family-summary")
        self.assertEqual(list(wb.active.values), [
            ("Customer", "Item Family", "Item", "TotalQty", "TotalSales"),
            ("Air Sample", "FAMILY-1", "Part-42", 2, 100),
            ("Other Air", "FAMILY-1", "Part-42", 2, 200),
        ])

    def test_excel_sheet_name_collisions_keep_customers_separate(self):
        self.query.side_effect = None
        self.query.return_value = [invoice("10", "Same/Air", 100), invoice("20", "SameAir", 200)]
        for period in ("year", "month", "quarter"):
            with self.subTest(period=period):
                wb = self.workbook(report="sales-workbook", period=period, month=2, quarter=1)
                self.assertEqual(wb.sheetnames, ["Summary", "SameAir", "SameAir_2"])
                self.assertEqual(wb["SameAir"].max_row, 2)
                self.assertEqual(wb["SameAir_2"].max_row, 2)
                self.assertEqual(wb["SameAir"].cell(2, 5).value, 100)
                self.assertEqual(wb["SameAir_2"].cell(2, 5).value, 200)

    def test_comparison_has_correct_changes_and_independent_dates(self):
        wb = self.workbook(report="comparison", period="month", month=2, year_b=2024, month_b=11, customer_id="10")
        self.assertEqual(wb.active.cell(5, 5).value, 100)
        self.assertEqual(wb.active.cell(5, 6).value, 50)
        self.assertEqual(wb.active.cell(5, 7).value, 50)
        self.assertEqual(wb.active.cell(5, 8).value, 1)
        queries = [call.args[1] for call in self.query.call_args_list]
        self.assertIn("2025-02-28", queries[0])
        self.assertIn("2024-11-01", queries[1])
        self.assertIn("2024-11-30", queries[1])

    def test_same_year_different_quarters_are_allowed(self):
        self.workbook(report="comparison", period="quarter", quarter=1, year_b=2025, quarter_b=4)
        queries = [call.args[1] for call in self.query.call_args_list]
        self.assertIn("2025-03-31", queries[0])
        self.assertIn("2025-10-01", queries[1])

    def test_invalid_filters_are_rejected_before_querying(self):
        cases = [
            {"month": 13}, {"quarter": 5}, {"year": 10000}, {"year": 0},
            {"customer_id": ""}, {"customer_id": "1' OR '1'='1"}, {"realmId": "abc"},
            {"report": "unknown"}, {"period": "month"}, {"period": "quarter"},
            {"report": "comparison"}, {"report": "comparison", "year_b": 2025},
            {"report": "comparison", "period": "month", "month": 1, "year_b": 2024},
            {"report": "batch-comparison", "year_b": 2024, "customer_id": "10"},
            {"report": "batch-comparison", "period": "quarter", "quarter": 1, "year_b": 2024, "quarter_b": 2},
        ]
        for case in cases:
            with self.subTest(case=case):
                status, _, _ = self.get(**({"realmId": "123", "year": 2025} | case))
                self.assertEqual(status, 422)
        self.query.assert_not_called()

    def test_empty_result_retains_column_headers(self):
        self.query.return_value = []
        self.query.side_effect = None
        wb = self.workbook(report="family-detail")
        self.assertEqual(wb.active.max_row, 1)
        self.assertEqual(wb.active.cell(1, 1).value, "Item Family")

    def test_text_and_long_part_numbers_stay_literal(self):
        data = invoice(name="=1+1")
        data["Line"][0]["Description"] = "=1+1"
        data["Line"][0]["SalesItemLineDetail"]["ItemRef"]["name"] = "00012345678901234567"
        self.query.side_effect = None
        self.query.return_value = [data]
        wb = self.workbook(report="invoice-lines")
        row = dict(zip(next(wb.active.values), list(wb.active.values)[1]))
        self.assertEqual(row["Item"], "00012345678901234567")
        self.assertEqual(row["Description"], "=1+1")
        self.assertTrue(all(cell.data_type != "f" for cell in wb.active[2]))

    def test_reconnect_and_upstream_errors_are_actionable(self):
        self.app.state.get_valid_access_token.side_effect = RuntimeError("RECONNECT_REQUIRED: missing")
        status, _, body = self.get(realmId="123", year=2025, report="invoice-lines")
        self.assertEqual(status, 401)
        self.assertIn("Reconnect", json.loads(body)["detail"])
        self.app.state.get_valid_access_token.side_effect = None
        self.query.side_effect = RuntimeError("QBO_QUERY_FAILED: private query")
        status, _, body = self.get(realmId="123", year=2025, report="invoice-lines")
        self.assertEqual(status, 502)
        self.assertNotIn(b"private query", body)

    def test_customer_pagination_includes_inactive_and_sorts(self):
        first = MagicMock(status_code=200)
        first.json.return_value = {"QueryResponse": {"Customer": [{"Id": str(i), "DisplayName": f"Zed {i}"} for i in range(1000)]}}
        second = MagicMock(status_code=200)
        second.json.return_value = {"QueryResponse": {"Customer": [{"Id": "1001", "DisplayName": "Alpha", "Active": False}]}}
        with patch.object(dashboard.requests, "get", side_effect=[first, second]) as get:
            status, _, body = self.get("/reports/dashboard/customers", realmId="123")
        self.assertEqual(status, 200)
        rows = json.loads(body)["customers"]
        self.assertEqual(len(rows), 1001)
        self.assertEqual(rows[0], {"id": "1001", "name": "Alpha", "active": False})
        self.assertIn("Active IN (true, false)", get.call_args_list[0].kwargs["params"]["query"])
        self.assertIn("STARTPOSITION 1001", get.call_args_list[1].kwargs["params"]["query"])

    def test_companies_do_not_expose_tokens_and_errors_are_generic(self):
        conn = MagicMock()
        conn.__enter__.return_value.cursor.return_value.__enter__.return_value.fetchall.return_value = [{"realm_id": "123"}]
        with patch.object(dashboard, "get_conn", return_value=conn):
            status, _, body = self.get("/reports/dashboard/companies")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["companies"][0]["id"], "123")
        with patch.object(dashboard, "get_conn", side_effect=RuntimeError("secret connection string")):
            status, _, body = self.get("/reports/dashboard/companies")
        self.assertEqual(status, 503)
        self.assertNotIn(b"secret", body)

    def test_page_and_assets_are_served(self):
        for path in ("/reports/dashboard", "/reports/dashboard/", "/reports/dashboard/assets/dashboard.css", "/reports/dashboard/assets/dashboard.js", "/reports/dashboard/assets/irt-logo.png"):
            with self.subTest(path=path):
                status, headers, body = self.get(path)
                self.assertEqual(status, 200)
                self.assertEqual(headers[b"cache-control"], b"no-store")
                self.assertTrue(body)
        status, _, _ = self.get("/reports/dashboard/assets/missing.txt")
        self.assertEqual(status, 422)

    def test_asset_urls_change_when_their_contents_change(self):
        with tempfile.TemporaryDirectory() as directory:
            assets = Path(directory)
            (assets / "index.html").write_text((dashboard.ASSETS / "index.html").read_text())
            (assets / "irt-logo.png").write_bytes((dashboard.ASSETS / "irt-logo.png").read_bytes())
            (assets / "dashboard.css").write_text("body { color: black; }")
            (assets / "dashboard.js").write_text("const title = 'old wording';")
            with patch.object(dashboard, "ASSETS", assets):
                _, _, first = self.get("/reports/dashboard")
                (assets / "dashboard.js").write_text("const title = 'updated wording';")
                _, _, second = self.get("/reports/dashboard")
        script_url = rb"/reports/dashboard/assets/dashboard.js\?v=[a-f0-9]{12}"
        style_url = rb"/reports/dashboard/assets/dashboard.css\?v=[a-f0-9]{12}"
        self.assertIsNotNone(re.search(script_url, first))
        self.assertNotEqual(re.search(script_url, first).group(), re.search(script_url, second).group())
        self.assertEqual(re.search(style_url, first).group(), re.search(style_url, second).group())


if __name__ == "__main__":
    unittest.main()
