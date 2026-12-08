"""Browser dashboard and Excel adapters for the invoice-line reports."""

import hashlib
import io
import re
from calendar import monthrange
from pathlib import Path
from typing import Literal

import requests
from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, StreamingResponse
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill

from db import get_conn
from reports import invoice_lines as reports

router = APIRouter(prefix="/reports/dashboard", tags=["report-dashboard"])
ASSETS = Path(__file__).parent / "dashboard_assets"
EXCEL_TYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
Report = Literal["sales-workbook", "invoice-lines", "family-summary", "family-detail", "comparison", "batch-comparison"]
Period = Literal["year", "month", "quarter"]


@router.get("", include_in_schema=False)
@router.get("/", include_in_schema=False)
def dashboard():
    html = (ASSETS / "index.html").read_text(encoding="utf-8")
    for filename in ("dashboard.css", "dashboard.js", "irt-logo.png"):
        version = hashlib.sha256((ASSETS / filename).read_bytes()).hexdigest()[:12]
        url = f"/reports/dashboard/assets/{filename}"
        html = html.replace(url, f"{url}?v={version}")
    return HTMLResponse(html, headers={"Cache-Control": "no-store"})


@router.get("/assets/{filename}", include_in_schema=False)
def asset(filename: Literal["dashboard.css", "dashboard.js", "login.js", "irt-logo.png"]):
    return FileResponse(ASSETS / filename, headers={"Cache-Control": "no-store"})


@router.get("/companies")
def companies():
    """List connected companies without exposing OAuth credentials."""
    try:
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("select realm_id from qbo_tokens order by realm_id")
                rows = cur.fetchall() or []
    except Exception:
        return JSONResponse({"message": "Could not load connected companies. Please try again."}, status_code=503)
    return {"companies": [{"id": str(row["realm_id"]), "name": f"QuickBooks company {row['realm_id']}"} for row in rows]}


def access_token(request: Request, realm_id: str):
    try:
        return request.app.state.get_valid_access_token(realm_id)
    except RuntimeError as exc:
        if str(exc).startswith("RECONNECT_REQUIRED"):
            raise HTTPException(401, "Reconnect this company to QuickBooks before downloading reports.") from exc
        raise HTTPException(502, "QuickBooks authorization failed. Please try again.") from exc


@router.get("/customers")
def customers(request: Request, realmId: str = Query(pattern=r"^[0-9]+$")):
    """Include inactive customers so historical sales remain selectable."""
    token = access_token(request, realmId)
    result = []
    start = 1
    try:
        while True:
            response = requests.get(
                f"{request.app.state.qbo_api_base}/v3/company/{realmId}/query",
                params={
                    "query": f"SELECT * FROM Customer WHERE Active IN (true, false) ORDER BY DisplayName STARTPOSITION {start} MAXRESULTS 1000",
                    "minorversion": "75",
                },
                headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
                timeout=60,
            )
            if response.status_code == 401:
                raise HTTPException(401, "Reconnect this company to QuickBooks to load customers.")
            response.raise_for_status()
            payload = response.json()
            if payload.get("Fault"):
                raise ValueError("QuickBooks query failed")
            batch = payload.get("QueryResponse", {}).get("Customer", []) or []
            for customer in batch:
                result.append({
                    "id": str(customer["Id"]),
                    "name": customer.get("DisplayName") or customer.get("FullyQualifiedName") or str(customer["Id"]),
                    "active": customer.get("Active", True),
                })
            if len(batch) < 1000:
                break
            start += 1000
    except (requests.RequestException, ValueError, KeyError):
        raise HTTPException(502, "Could not load customers from QuickBooks. Please try again.")
    return {"customers": sorted(result, key=lambda row: row["name"].casefold())}


def period_dates(period: Period, year: int, month: int | None, quarter: int | None):
    if period == "year":
        return f"{year:04d}-01-01", f"{year:04d}-12-31"
    if period == "month":
        if month is None:
            raise HTTPException(422, "Select a month for each period.")
        return f"{year:04d}-{month:02d}-01", f"{year:04d}-{month:02d}-{monthrange(year, month)[1]:02d}"
    if quarter is None:
        raise HTTPException(422, "Select a quarter for each period.")
    first_month = (quarter - 1) * 3 + 1
    last_month = first_month + 2
    return f"{year:04d}-{first_month:02d}-01", f"{year:04d}-{last_month:02d}-{monthrange(year, last_month)[1]:02d}"


def rows_workbook(rows: list[dict], headers: list[str], title: str, filename: str):
    wb = Workbook()
    ws = wb.active
    ws.title = title
    ws.append(headers)
    for row in rows:
        ws.append([row.get(header, "") for header in headers])
        # Keep part numbers, descriptions and customer names as literal text.
        for cell in ws[ws.max_row]:
            if isinstance(cell.value, str):
                if "Item" in headers and cell.column == headers.index("Item") + 1:
                    match = re.fullmatch(r'="(\d+)"', cell.value)
                    if match:
                        cell.value = match.group(1)
                cell.data_type = "s"
    for cell in ws[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="153E57")
    ws.freeze_panes = "A2"
    ws.auto_filter.ref = ws.dimensions
    reports.autosize_worksheet_columns(ws)
    output = io.BytesIO()
    wb.save(output)
    output.seek(0)
    return StreamingResponse(output, media_type=EXCEL_TYPE, headers={"Content-Disposition": f'attachment; filename="{filename}"'})


@router.get("/download")
def download(
    request: Request,
    realmId: str = Query(pattern=r"^[0-9]+$"),
    report: Report = "sales-workbook",
    period: Period = "year",
    year: int = Query(ge=1, le=9999),
    month: int | None = Query(default=None, ge=1, le=12),
    quarter: int | None = Query(default=None, ge=1, le=4),
    year_b: int | None = Query(default=None, ge=1, le=9999),
    month_b: int | None = Query(default=None, ge=1, le=12),
    quarter_b: int | None = Query(default=None, ge=1, le=4),
    customer_id: str | None = Query(default=None, pattern=r"^[0-9]+$"),
):
    start, end = period_dates(period, year, month, quarter)
    kwargs = {"request": request, "realmId": realmId, "customer_id": customer_id}
    try:
        if report in ("comparison", "batch-comparison"):
            if report == "batch-comparison" and (period != "year" or customer_id is not None):
                raise HTTPException(422, "Batch comparison uses whole years and the configured batch customers.")
            if year_b is None:
                raise HTTPException(422, "Select the year for Period B.")
            dates_b = period_dates(period, year_b, month_b, quarter_b)
            if (start, end) == dates_b:
                raise HTTPException(422, "Choose two different periods to compare.")
            if report == "batch-comparison":
                access_token(request, realmId)
                return reports.compare_invoice_lines_summary_year_vs_year_batch(request, realmId, year, year_b)
            if period == "year":
                return reports.compare_invoice_lines_summary_year_vs_year(**kwargs, year_a=year, year_b=year_b)
            if period == "month":
                return reports.compare_invoice_lines_summary_month_vs_month(**kwargs, year_a=year, month_a=month, year_b=year_b, month_b=month_b)
            return reports.compare_invoice_lines_summary_quarter_vs_quarter(**kwargs, year_a=year, quarter_a=quarter, year_b=year_b, quarter_b=quarter_b)

        if report == "sales-workbook":
            if period == "year":
                return reports.download_invoice_lines_excel_for_year(**kwargs, year=year)
            if period == "month":
                return reports.download_invoice_lines_excel_for_month(**kwargs, year=year, month=month)
            return reports.download_invoice_lines_excel_for_quarter(**kwargs, year=year, quarter=quarter)

        token = access_token(request, realmId)
        query = reports.build_invoice_query(start, end, customer_id)
        invoices = reports.qbo_query_all(realmId, query, token, request.app.state.qbo_api_base)
        invoices = reports.safe_filter_invoices_by_customer(invoices, customer_id)
        lines = [line for invoice in invoices for line in reports.flatten_invoice_lines(invoice)]
        include_customer = customer_id is None
        headers = ["Invoice #", "Invc Date", "P.O. Number", "Amount", "Description", "Work Order", "Item", "Unit Price", "Qty"]
        if include_customer:
            headers.insert(2, "Customer")
        if report in ("family-summary", "family-detail"):
            lines = reports.attach_family_codes(request, lines)
        if report == "family-summary":
            rows = reports.group_lines_by_family(lines, include_customer)
            headers = (["Customer"] if include_customer else []) + ["Item Family", "Item", "TotalQty", "TotalSales"]
        else:
            if report == "family-detail":
                lines.sort(key=lambda row: (str(row.get("CustomerName", "")), str(row.get("FamilyCode", "")), str(row.get("TxnDate", ""))))
                headers.insert(0, "Item Family")
            rows = [reports.detail_row_for_excel(row, include_customer) for row in lines]
        suffix = str(year) + (f"_{month:02d}" if period == "month" else f"_Q{quarter}" if period == "quarter" else "")
        filename = f"{report}_{suffix}" + (f"_customer_{customer_id}" if customer_id else "") + ".xlsx"
        return rows_workbook(rows, headers, "Summary" if report == "family-summary" else "Detail", filename)
    except HTTPException:
        raise
    except (RuntimeError, requests.RequestException) as exc:
        if str(exc).startswith(("RECONNECT_REQUIRED", "AUTH_401")):
            raise HTTPException(401, "Reconnect this company to QuickBooks before downloading reports.") from exc
        raise HTTPException(502, "Could not generate the report. Please try again.") from exc
