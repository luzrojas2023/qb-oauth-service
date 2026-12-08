"""Regression coverage for annual invoice-line export queries."""

import unittest
from unittest.mock import Mock, patch

from reports.invoice_lines_all import qbo_query_all


class AnnualInvoiceQueryTests(unittest.TestCase):
    @patch("reports.invoice_lines_all.requests.get")
    def test_collects_all_invoice_pages(self, get):
        pages = [
            {"QueryResponse": {"Invoice": [{"Id": "1"}, {"Id": "2"}]}},
            {"QueryResponse": {"Invoice": [{"Id": "3"}]}},
        ]
        get.side_effect = [
            Mock(status_code=200, content=b"json", json=Mock(return_value=page))
            for page in pages
        ]

        invoices = qbo_query_all(
            "test-realm", "SELECT * FROM Invoice", "test-token",
            "https://example.test", page_size=2,
        )

        self.assertEqual(invoices, [{"Id": "1"}, {"Id": "2"}, {"Id": "3"}])
        self.assertEqual(get.call_count, 2)
        queries = [call.kwargs["params"]["query"] for call in get.call_args_list]
        self.assertEqual(queries, [
            "SELECT * FROM Invoice STARTPOSITION 1 MAXRESULTS 2",
            "SELECT * FROM Invoice STARTPOSITION 3 MAXRESULTS 2",
        ])

    @patch("reports.invoice_lines_all.requests.get")
    def test_no_invoices_returns_empty_list(self, get):
        get.return_value = Mock(
            status_code=200, content=b"json", json=Mock(return_value={"QueryResponse": {}}),
        )
        self.assertEqual(qbo_query_all(
            "test-realm", "SELECT * FROM Invoice", "test-token", "https://example.test",
        ), [])
        get.assert_called_once()
