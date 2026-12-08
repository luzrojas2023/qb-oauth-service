import asyncio
import json
import time
import unittest
from contextlib import ExitStack
from http.cookies import SimpleCookie
from unittest.mock import MagicMock, patch

import requests
from fastapi import FastAPI

import dashboard_auth as auth
from reports.dashboard import router as dashboard_router
from test_dashboard import asgi_get


def response(status=200, payload=None):
    result = MagicMock(status_code=status)
    result.json.return_value = payload or {}
    return result


class AuthTests(unittest.TestCase):
    def setUp(self):
        self.settings = auth.AuthSettings("https://auth.example", "test-publishable-key", "https://reports.example")
        self.app = FastAPI()
        auth.configure_auth(self.app, self.settings)
        self.app.include_router(dashboard_router)

        def private_data():
            return {"private": True}

        for path in ("/reports/invoice_lines/year/2026", "/reports/invoices/year/2026", "/reports/invoices_all/year/2026", "/reports/invoice_lines_all/year/2026", "/qbo/company-info", "/auth/status", "/updates/invoices/123"):
            self.app.add_api_route(path, private_data, methods=["GET"])
        self.app.add_api_route("/health", lambda: {"ok": True}, methods=["GET"])
        self.app.add_api_route("/db-health", lambda: {"ok": 1}, methods=["GET"])
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.get_user = self.stack.enter_context(patch.object(auth.requests, "get"))
        self.get_user.return_value = response(payload={"id": "user-1", "email": "lrojas@irtaero.com", "email_confirmed_at": "2026-12-08T00:00:00Z"})
        self.post_auth = self.stack.enter_context(patch.object(auth.requests, "post"))
        self.post_auth.return_value = response(payload={"access_token": "test-access-token", "refresh_token": "private-refresh-token", "expires_in": 3600})

    def request(self, path, *, method="GET", body=None, cookies=None, origin=None, extra_headers=(), app=None):
        headers = list(extra_headers)
        if body is not None:
            headers.append((b"content-type", b"application/json"))
        if cookies:
            headers.append((b"cookie", "; ".join(f"{key}={value}" for key, value in cookies.items()).encode()))
        if origin:
            headers.append((b"origin", origin.encode()))
        return asyncio.run(asgi_get(app or self.app, path, {}, method=method, headers=headers, body=json.dumps(body).encode() if body is not None else b"", scheme="https", raw_headers=True))

    def sign_in(self, email="lrojas@irtaero.com", origin="https://reports.example"):
        return self.request("/auth/login", method="POST", body={"email": email, "password": "separate-test-password"}, origin=origin)

    @staticmethod
    def cookies(headers):
        result = SimpleCookie()
        for key, value in headers:
            if key.lower() == b"set-cookie":
                result.load(value.decode())
        return result

    def test_settings_require_https_except_loopback(self):
        self.assertTrue(self.settings.configured)
        for base in ("http://reports.example", "https://reports.example/path", "https://reports.example?x=1", "https://user:password@reports.example"):
            self.assertFalse(auth.AuthSettings("https://auth.example", "key", base).configured, base)
        self.assertTrue(auth.AuthSettings("https://auth.example", "key", "http://127.0.0.1:8000").configured)
        self.assertFalse(auth.AuthSettings("http://auth.example", "key", "https://reports.example").configured)

    def test_anonymous_users_cannot_access_any_data_route(self):
        paths = ("/reports/dashboard/companies", "/reports/dashboard/customers", "/reports/dashboard/download", "/reports/invoice_lines/year/2026", "/reports/invoices/year/2026", "/reports/invoices_all/year/2026", "/reports/invoice_lines_all/year/2026", "/updates/invoices/123", "/qbo/company-info", "/auth/status", "/auth/me", "/openapi.json")
        for path in paths:
            with self.subTest(path=path):
                status, _, body = self.request(path)
                self.assertEqual(status, 401)
                self.assertEqual(json.loads(body)["error"], "sign_in_required")
        self.get_user.assert_not_called()

    def test_dashboard_navigation_redirects_to_sign_in(self):
        for path in ("/", "/reports/dashboard", "/reports/dashboard/", "/connect", "/docs"):
            status, headers, _ = self.request(path)
            self.assertEqual(status, 303)
            self.assertEqual(dict(headers)[b"location"], b"/login")

    def test_login_page_and_required_assets_are_public(self):
        for path in ("/health", "/db-health", "/login", "/reports/dashboard/assets/dashboard.css", "/reports/dashboard/assets/login.js", "/reports/dashboard/assets/irt-logo.png"):
            status, _, body = self.request(path)
            self.assertEqual(status, 200, path)
            self.assertTrue(body)
        _, _, html = self.request("/login")
        self.assertIn(b'type="password"', html)
        self.assertNotIn(b"test-publishable-key", html)
        self.assertNotIn(b"{{MESSAGE}}", html)

    def test_successful_sign_in_sets_http_only_secure_session(self):
        status, headers, body = self.sign_in()
        self.assertEqual(status, 200, body)
        cookies = self.cookies(headers)
        self.assertEqual(cookies["__Host-irt_reports"].value, "test-access-token")
        for cookie in cookies.values():
            self.assertTrue(cookie["httponly"])
            self.assertTrue(cookie["secure"])
            self.assertEqual(cookie["path"], "/")
            self.assertEqual(cookie["max-age"], "3600")
            self.assertEqual(cookie["domain"], "")
        self.assertEqual(cookies["__Host-irt_reports"]["samesite"], "lax")
        self.assertEqual(cookies["__Host-irt_reports_csrf"]["samesite"], "strict")
        self.assertNotIn(b"test-access-token", body)
        self.assertNotIn(b"private-refresh-token", body)
        self.assertNotIn("private-refresh-token", str(headers))
        self.assertEqual(self.post_auth.call_args.kwargs["params"], {"grant_type": "password"})

    def test_second_authorized_account_can_sign_in(self):
        self.get_user.return_value = response(payload={"id": "user-2", "email": "crivera@irtaero.com", "email_confirmed_at": "2026-12-08T00:00:00Z"})
        status, _, _ = self.sign_in(" CRIVERA@irtaero.com ")
        self.assertEqual(status, 200)

    def test_unknown_account_is_rejected_without_authentication_call(self):
        status, _, body = self.sign_in("outsider@irtaero.com")
        self.assertEqual(status, 401)
        self.assertIn(b"email or password is incorrect", body)
        self.post_auth.assert_not_called()

    def test_wrong_password_does_not_set_cookies_or_leak_provider_errors(self):
        self.post_auth.return_value = response(status=400, payload={"error": "sensitive provider response"})
        status, headers, body = self.sign_in()
        self.assertEqual(status, 401)
        self.assertFalse(self.cookies(headers))
        self.assertNotIn(b"sensitive", body)

    def test_login_requires_exact_origin(self):
        for origin in (None, "https://attacker.example", "https://reports.example.attacker.example"):
            status, _, _ = self.sign_in(origin=origin)
            self.assertEqual(status, 403)
        self.post_auth.assert_not_called()

    def test_rate_limit_blocks_repeated_password_attempts(self):
        self.post_auth.return_value = response(status=400)
        for _ in range(10):
            self.assertEqual(self.sign_in()[0], 401)
        status, headers, _ = self.sign_in()
        self.assertEqual(status, 429)
        self.assertEqual(dict(headers)[b"retry-after"], b"900")
        self.assertEqual(self.post_auth.call_count, 10)

    def test_invalid_or_unauthorized_cookies_never_grant_access(self):
        for payload in ({"id": "user-3", "email": "outsider@irtaero.com", "email_confirmed_at": "yes"}, {"id": "user-1", "email": "lrojas@irtaero.com"}, {"email": "lrojas@irtaero.com", "email_confirmed_at": "yes"}):
            self.get_user.return_value = response(payload=payload)
            self.assertEqual(self.request("/reports/invoice_lines/year/2026", cookies={"__Host-irt_reports": "forged-token"})[0], 401)
        self.get_user.return_value = response(status=401)
        self.assertEqual(self.request("/reports/dashboard/download", cookies={"__Host-irt_reports": "expired-token"})[0], 401)

    def test_verified_account_can_access_original_api_and_identity(self):
        cookies = {"__Host-irt_reports": "valid-token", "__Host-irt_reports_csrf": "csrf"}
        status, headers, body = self.request("/reports/invoice_lines/year/2026", cookies=cookies)
        self.assertEqual(status, 200)
        self.assertEqual(dict(headers)[b"cache-control"], b"no-store")
        self.assertEqual(json.loads(body), {"private": True})
        status, _, body = self.request("/auth/me", cookies=cookies)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body), {"email": "lrojas@irtaero.com", "csrf_token": "csrf"})
        self.assertEqual(self.get_user.call_args.kwargs["headers"]["Authorization"], "Bearer valid-token")

    def test_provider_outage_denies_data_and_does_not_leak_credentials(self):
        self.get_user.side_effect = requests.Timeout("private details")
        status, _, body = self.request("/reports/dashboard/download", cookies={"__Host-irt_reports": "valid-token"})
        self.assertEqual(status, 503)
        self.assertNotIn(b"private details", body)
        self.assertNotIn(b"valid-token", body)

    def test_token_user_must_match_the_requested_account(self):
        self.get_user.return_value = response(payload={"id": "user-2", "email": "crivera@irtaero.com", "email_confirmed_at": "yes"})
        self.assertEqual(self.sign_in()[0], 401)

    def test_provider_lifetime_is_respected_and_capped_at_one_hour(self):
        for expiry, expected in ((120, "120"), (7200, "3600")):
            self.post_auth.return_value = response(payload={"access_token": "token", "expires_in": expiry})
            status, headers, _ = self.sign_in()
            self.assertEqual(status, 200)
            self.assertEqual(self.cookies(headers)["__Host-irt_reports"]["max-age"], expected)

    def test_sign_out_checks_csrf_and_clears_both_cookies(self):
        cookies = {"__Host-irt_reports": "token", "__Host-irt_reports_csrf": "csrf"}
        status, _, _ = self.request("/auth/logout", method="POST", cookies=cookies, origin="https://reports.example")
        self.assertEqual(status, 403)
        self.post_auth.assert_not_called()
        status, headers, body = self.request("/auth/logout", method="POST", cookies=cookies, origin="https://reports.example", extra_headers=[(b"x-csrf-token", b"csrf")])
        self.assertEqual(status, 200)
        for cookie in self.cookies(headers).values():
            self.assertEqual(cookie["max-age"], "0")
        self.assertTrue(json.loads(body)["signed_out"])
        self.assertEqual(self.post_auth.call_args.kwargs["params"], {"scope": "local"})

    def test_service_key_only_bypasses_login_for_invoice_integration(self):
        headers = [(b"x-api-key", b"existing-service-key")]
        with patch.dict("os.environ", {"APP_API_KEY": "existing-service-key"}):
            self.assertEqual(self.request("/updates/invoices/123", extra_headers=headers)[0], 200)
            self.assertEqual(self.request("/reports/dashboard/download", extra_headers=headers)[0], 401)
            self.assertEqual(self.request("/updates/invoices/123", extra_headers=[(b"x-api-key", b"wrong")])[0], 401)

    def test_missing_configuration_keeps_health_available_but_blocks_data(self):
        app = FastAPI()
        auth.configure_auth(app, auth.AuthSettings("", "", ""))
        app.add_api_route("/health", lambda: {"ok": True})
        status, _, body = self.request("/reports/dashboard/download", app=app)
        self.assertEqual(status, 503)
        self.assertEqual(json.loads(body)["error"], "sign_in_not_configured")
        self.assertEqual(self.request("/health", app=app)[0], 200)
        status, _, html = self.request("/login", app=app)
        self.assertEqual(status, 503)
        self.assertIn(b"disabled", html)

    def test_main_app_has_no_anonymous_report_routes(self):
        from main import app
        for route in app.routes:
            path = getattr(route, "path", "")
            if path.startswith("/reports/") and "/assets/" not in path:
                path = path.replace("{year}", "2026").replace("{month}", "1").replace("{quarter}", "1").replace("{year_a}", "2026").replace("{year_b}", "2025").replace("{month_a}", "1").replace("{month_b}", "2").replace("{quarter_a}", "1").replace("{quarter_b}", "2")
                with self.subTest(path=path):
                    status, _, _ = self.request(path, app=app)
                    self.assertIn(status, (303, 401, 503))

    def test_database_health_is_public_and_queries_the_database(self):
        from main import app
        conn = MagicMock()
        cursor = conn.__enter__.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = {"ok": 1}
        with patch("main.get_conn", return_value=conn):
            status, headers, body = self.request("/db-health", app=app)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body), {"ok": 1})
        self.assertEqual(dict(headers)[b"cache-control"], b"no-store")
        cursor.execute.assert_called_once_with("select 1 as ok;")
        self.get_user.assert_not_called()

    def test_database_health_failure_returns_only_status(self):
        from main import app
        with patch("main.get_conn", side_effect=RuntimeError("sensitive connection details")):
            status, headers, body = self.request("/db-health", app=app)
        self.assertEqual(status, 503)
        self.assertEqual(json.loads(body), {"ok": False})
        self.assertEqual(dict(headers)[b"cache-control"], b"no-store")
        self.assertNotIn(b"sensitive connection details", body)


if __name__ == "__main__":
    unittest.main()
