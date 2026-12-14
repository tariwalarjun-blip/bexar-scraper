"""
Bexar County Foreclosure Scraper - v25

Changes from v24:
- NEW "inbox" workflow (the county site now blocks all automation with a Cloudflare
  check). You copy the rows from the county results page in your normal browser and
  paste them into the "New Filings" tab of the sheet, starting in cell A2. The script
  reads each row in whatever column order it lands (first date = recorded, second
  date = sale, last cell with a street address = address), applies all the same rules
  as before (already in sheet / same dates / refile handling / CAD owner, LLC, single
  family, min value), and writes the outcome into column Z of that row. Rows with
  something in column Z are never processed twice.
- RUN_MODE: "inbox" (default) = process pasted rows + CAD backfill
            "full"   = county scrape (blocked right now) + inbox + backfill
            "backfill" = only the CAD backfill
- Date comparison ignores formatting (12/9/2026 == 12/09/2026).
- Addresses like "STREET, CITY, TX 78112" are parsed too.
- Runs fine on GitHub Actions: nothing in inbox mode touches the county site.

Changes from v23:
- The county site returns 403 to the automated browser even from a home PC, so
  the browser can now be switched to the real Google Chrome install:
    BROWSER_CHANNEL=chrome   (in .env)  uses installed Chrome instead of the bundled test browser
    HEADLESS=false           (in .env)  shows the Chrome window (hardest to detect)
  If the channel can't be launched it falls back to the bundled browser.

Changes from v22:
- Built for running many times a day (speed to lead). The backfill now tries each
  row at most ONCE PER DAY, so hourly runs don't use up a row's 10 tries in a
  morning. New rows that miss CAD are stamped as "tried today" so the backfill
  doesn't immediately re-try them in the same run.

Changes from v21:
- The county site (publicsearch.us) answers HTTP 403 to GitHub's servers. v22:
    * clearly reports "COUNTY SITE BLOCKED THIS MACHINE (HTTP 403)" and stops
      retrying immediately instead of burning ~4 minutes
    * hides the obvious headless-browser giveaways (a long shot, not a guarantee)
    * supports an optional PROXY_URL env var (county site only, CAD goes direct)
    * runs unchanged on your own PC, where the county site does not block you
- Backfill still runs even when the county scrape is blocked.

Changes from v20:
- REMOVED: BatchData (skip trace + property lookup), doc number capture, and all
  trustee-related logic. Column G stays in the sheet, blank. Columns S-X
  (phone / email / equity / AVM / loan / potential) are no longer filled.
- NEW: CAD backfill. After the normal scrape, every row with CAD Match = NO is
  re-tried against the Bexar CAD site and only BLANK cells are filled in
  (owner, mailing address, appraised value, last sale date, property type).
  Existing values are never overwritten.
    * soonest auction first, skips DEAD rows and auctions that already passed
    * max 10 tries per row (tracked in Z "Backfill Tries" / AA "Last Backfill")
    * at most BACKFILL_LIMIT rows per run (default 40)
    * if CAD says LLC / non-single-family / under $80k the row is marked DEAD
      (only if DK Status is blank; otherwise it is left alone and logged)
- NEW: RUN_MODE env var. "full" (default) = county scrape + backfill.
  "backfill" = skip the county scrape, only fix incomplete rows.
- NEW: CAD circuit breaker. If the CAD site can't be used 3 times in a row, CAD
  is switched off for the rest of the run (no more 40-second waits per address),
  rows are still created, and the run fails loudly at the end.
- NEW: CAD diagnostics (URL, title, page text, screenshot) when CAD can't be used.
- NEW: Address matching uses house number + first street word + zip, so
  "8013 FOREST BRIDGE" and "8013 FOREST BRG" are treated as the same house.
  Same address twice in one run no longer creates two rows.
- Kept from v20: Next-button paging, county page diagnostics, loud failure on an
  incomplete county scrape.
"""

import os
import re
import time
import json
import logging
import urllib.request
from urllib.parse import urlparse
from datetime import datetime, timedelta
from dotenv import load_dotenv

import gspread
from google.oauth2.service_account import Credentials
from playwright.sync_api import sync_playwright

load_dotenv()

CREDENTIALS_FILE   = os.environ["GOOGLE_SHEETS_CREDENTIALS"]
SHEET_ID           = os.environ.get("SHEET_ID", "1Z9l13Z62LuTJy2hP3ttlYJyWfK253eMvvtWQ5D0iLKo")
ZAPIER_WEBHOOK_URL = os.environ.get("ZAPIER_WEBHOOK_URL", "")
RUN_MODE           = os.environ.get("RUN_MODE", "inbox").strip().lower()
if RUN_MODE not in ("full", "inbox", "backfill"):
    RUN_MODE = "inbox"
INBOX_TAB          = os.environ.get("INBOX_TAB", "New Filings")

SHEET_TAB          = "Sheet1"
REFILE_TAB         = "Refile Log"
MAX_DAYS_BACK      = 30
MIN_APPRAISAL      = 35000
PAGE_DELAY_SECONDS = 5

MAX_BACKFILL_TRIES   = 10
MAX_BACKFILL_PER_RUN = int(os.environ.get("BACKFILL_LIMIT", "40") or "40")
CAD_FAIL_LIMIT       = 3
BROWSER_CHANNEL      = os.environ.get("BROWSER_CHANNEL", "").strip()
HEADLESS             = os.environ.get("HEADLESS", "true").strip().lower() != "false"

# Optional proxy for the COUNTY site only, e.g. http://user:pass@host:port
PROXY_URL    = os.environ.get("PROXY_URL", "").strip()
COUNTY_STATE = {"blocked": False}

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

CAD_SEARCH_URL = "https://bexar.trueautomation.com/clientdb/?cid=110"

STREET_SUFFIXES = {
    "ST", "STREET", "DR", "DRIVE", "RD", "ROAD", "LN", "LANE",
    "BLVD", "BOULEVARD", "AVE", "AVENUE", "CT", "COURT", "CIR",
    "CIRCLE", "WAY", "TRL", "TRAIL", "PKWY", "PARKWAY", "PL",
    "PLACE", "LOOP", "PASS", "PATH", "RUN", "CV", "COVE", "XING",
    "CROSSING", "HWY", "HIGHWAY", "LACE", "RIDGE", "GLEN", "PARK",
    "BEND", "CREEK", "HILLS", "VIEW", "WOOD", "WOODS", "MEADOW",
    "MEADOWS", "VALLEY", "HOLLOW", "HOLW", "GROVE", "TRACE", "BAY",
    "VISTA", "KNOLL", "KNOLLS", "SPRING", "SPRINGS", "FALLS",
    "FIELD", "FIELDS", "POINT", "PT", "POINTE", "TERRACE", "TER",
    "BLUFF", "BLUFFS", "CANYON", "CLIFF", "CLIFFS", "CREST",
    "GATE", "GATES", "HAVEN", "HEIGHTS", "HTS", "HILL", "HILLS",
    "MANOR", "MILL", "MILLS", "MOUNT", "MT", "OVAL", "PIKE",
    "PINE", "PINES", "PRAIRIE", "RANCH", "RIDGE", "SQUARE", "SQ",
    "SUMMIT", "TRACE", "TRAIL", "TRAILS", "VILLAGE", "VLG",
    "WALK", "WELL", "WELLS", "ESTATES", "ESTATE", "LAKES", "LAKE",
    "SHORES", "SHORE", "CHASE", "COMMON", "COMMONS", "CROSSING",
}

DIRECTIONALS = {"N", "S", "E", "W", "NE", "NW", "SE", "SW",
                "NORTH", "SOUTH", "EAST", "WEST"}

LLC_KEYWORDS = {
    "LLC", "INC", "CORP", "CORPORATION", "LP", "LTD", "LIMITED",
    "TRUST", "PROPERTIES", "HOLDINGS", "INVESTMENTS", "REALTY",
    "REAL ESTATE", "PARTNERS", "GROUP", "ENTERPRISES", "VENTURES",
    "FUND", "CAPITAL", "ASSETS", "MANAGEMENT",
}

BASE_URL = (
    "https://bexar.tx.publicsearch.us/results"
    "?department=FC&limit=50&searchType=advancedSearch"
    "&sort=desc&sortBy=recordedDate&offset={offset}"
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)


# ─────────────────────────────────────────────
# Utilities
# ─────────────────────────────────────────────

def parse_date(date_str):
    try:
        return datetime.strptime(date_str.strip(), "%m/%d/%Y")
    except Exception:
        return None


def parse_address(full_address):
    """
    Parse from the right so unit numbers and missing zips don't shift the columns.
    '1045 SHOOK AVE, #121, SAN ANTONIO, TEXAS, 78212' -> street keeps the unit.
    """
    parts = [p.strip() for p in full_address.split(",") if p.strip()]
    state = "TX"
    zip_  = ""
    city  = ""
    rest  = parts[:]

    if rest:
        m = re.match(r"^([A-Za-z]{2,5})\s+(\d{5})(?:-\d{4})?$", rest[-1])
        if m:                                           # "TX 78112"
            state, zip_ = m.group(1), m.group(2)
            rest.pop()
        elif re.match(r"^\d{5}(?:-\d{4})?$", rest[-1]):   # "78112"
            zip_ = rest.pop()[:5]
    if rest and rest[-1].upper() in ("TEXAS", "TX"):
        state = rest.pop()
    if len(rest) > 1:
        city = rest.pop()

    street = ", ".join(rest) if rest else full_address
    if state.upper() == "TEXAS":
        state = "TX"
    return street.strip().upper(), city.strip(), state.strip(), zip_.strip()


def match_key(street, zip_=""):
    """
    Key used to decide whether two filings are the same house.
    house number + first street-name word (directionals ignored) + 5-digit zip.
    '8013 FOREST BRIDGE' and '8013 FOREST BRG' both -> '8013|FOREST|78233'.
    """
    tokens = street.upper().replace(",", " ").split()
    if not tokens:
        return ""
    house = tokens[0]
    name  = ""
    for t in tokens[1:]:
        if t in DIRECTIONALS:
            continue
        name = t
        break
    z = re.sub(r"\D", "", zip_ or "")[:5]
    return f"{house}|{name}|{z}"


def strip_street_suffix(street):
    street = street.split(",")[0]          # drop ", #121" style unit parts
    tokens = street.upper().split()
    while tokens and tokens[-1] in STREET_SUFFIXES:
        tokens = tokens[:-1]
    if len(tokens) > 1:
        filtered = [tokens[0]] + [t for t in tokens[1:] if t not in DIRECTIONALS]
        tokens = filtered
    return " ".join(tokens)


def is_llc_owner(owner_name):
    if not owner_name:
        return False
    upper = owner_name.upper()
    for kw in LLC_KEYWORDS:
        if kw in upper:
            return True
    return False


def generate_bexar_id(street, recorded_date):
    try:
        d = datetime.strptime(recorded_date, "%m/%d/%Y")
        date_part = d.strftime("%Y%m%d")
    except Exception:
        date_part = recorded_date.replace("/", "")
    street_key = re.sub(r"[^A-Z0-9]", "", street.upper())[:12]
    return f"BEXAR-{date_part}-{street_key}"


def days_until_auction(sale_date_str):
    dt = parse_date(sale_date_str)
    if not dt:
        return ""
    delta = (dt.date() - datetime.now().date()).days
    return max(0, delta)


def goto_with_retry(page, url, retries=3, delay=5):
    for attempt in range(1, retries + 1):
        try:
            page.goto(url, wait_until="networkidle", timeout=60000)
            return True
        except Exception as e:
            log.warning(f"  Page load attempt {attempt}/{retries} failed: {e}")
            if COUNTY_STATE["blocked"] and "publicsearch.us" in url:
                log.error("  County site returned 403 — not retrying (blocked).")
                return False
            if attempt < retries:
                time.sleep(delay)
    return False


def cell_at(row, idx):
    return row[idx].strip() if len(row) > idx else ""


def launch_browser(p, use_proxy=False):
    kwargs = {
        "headless": HEADLESS,
        "args": ["--disable-blink-features=AutomationControlled"],
    }
    if BROWSER_CHANNEL:
        kwargs["channel"] = BROWSER_CHANNEL
    if use_proxy and PROXY_URL:
        u = urlparse(PROXY_URL)
        proxy = {"server": f"{u.scheme}://{u.hostname}:{u.port}"}
        if u.username:
            proxy["username"] = u.username
            proxy["password"] = u.password or ""
        kwargs["proxy"] = proxy
        log.info(f"  Using proxy {u.hostname}:{u.port} for the county site")
    try:
        return p.chromium.launch(**kwargs)
    except Exception as e:
        if "channel" in kwargs:
            log.warning(f"  Could not launch '{BROWSER_CHANNEL}' ({e}); using bundled browser")
            kwargs.pop("channel")
            return p.chromium.launch(**kwargs)
        raise


def new_context(browser):
    context = browser.new_context(
        viewport={"width": 1280, "height": 900},
        user_agent=USER_AGENT,
        locale="en-US",
        timezone_id="America/Chicago",
        extra_http_headers={"Accept-Language": "en-US,en;q=0.9"},
    )
    context.add_init_script(
        "Object.defineProperty(navigator, 'webdriver', {get: () => undefined});"
    )
    return context


# ─────────────────────────────────────────────
# Zapier webhook ping
# ─────────────────────────────────────────────

def ping_zapier(row_data: dict):
    if not ZAPIER_WEBHOOK_URL:
        log.warning("  ZAPIER_WEBHOOK_URL not set — skipping webhook ping")
        return
    try:
        payload = json.dumps(row_data).encode("utf-8")
        req = urllib.request.Request(
            ZAPIER_WEBHOOK_URL,
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            status = resp.getcode()
            log.info(f"  Zapier webhook ping: HTTP {status}")
    except Exception as e:
        log.warning(f"  Zapier webhook ping failed: {e}")


# ─────────────────────────────────────────────
# Bexar CAD Lookup
# ─────────────────────────────────────────────
# cad_lookup returns:
#   dict with data  -> found
#   {}              -> no data (miss, or CAD site unusable)
#   None            -> disqualified (LLC / non-single-family / below min value)

CAD_STATE = {"fails": 0, "disabled": False, "last_call_infra_fail": False}


def cad_infra_ok():
    CAD_STATE["fails"] = 0


def cad_infra_fail(page, why):
    """The CAD site itself couldn't be used (not just 'no match for this address')."""
    CAD_STATE["fails"] += 1
    CAD_STATE["last_call_infra_fail"] = True
    n = CAD_STATE["fails"]
    log.warning(f"  CAD SITE PROBLEM ({n}/{CAD_FAIL_LIMIT}): {why}")
    try:
        body = page.locator("body").inner_text()[:400].replace("\n", " | ")
        log.warning(f"  DIAG CAD url={page.url} | title={page.title()}")
        log.warning(f"  DIAG CAD body: {body}")
        page.screenshot(path=f"debug_cad_fail{n}.png", full_page=True)
    except Exception as e:
        log.warning(f"  DIAG CAD failed: {e}")
    if n >= CAD_FAIL_LIMIT:
        CAD_STATE["disabled"] = True
        log.error(
            f"  CAD circuit breaker OPEN: {CAD_FAIL_LIMIT} failures in a row. "
            f"CAD lookups are switched off for the rest of this run. "
            f"Rows will still be created and can be backfilled later."
        )


def cad_search(page, term):
    """Type a term into the CAD search box and press Enter. Returns True if it worked."""
    selectors = ["input[name='PropertySearch']", "#PropertySearch",
                 "input[type='text']", "input.search"]
    for i, selector in enumerate(selectors):
        try:
            sb = page.locator(selector).first
            sb.wait_for(timeout=10000 if i == 0 else 4000)
            sb.fill(term)
            page.keyboard.press("Enter")
            page.wait_for_load_state("networkidle", timeout=30000)
            time.sleep(2)
            return True
        except Exception:
            continue
    return False


def cad_lookup(page, street):
    CAD_STATE["last_call_infra_fail"] = False

    if CAD_STATE["disabled"]:
        log.info(f"  CAD skipped (circuit breaker open): {street}")
        return {}

    search_term = strip_street_suffix(street)
    if not search_term:
        log.warning(f"  CAD: Could not build search term from '{street}'")
        return {}

    log.info(f"  CAD lookup: '{search_term}'")

    try:
        if not goto_with_retry(page, CAD_SEARCH_URL, retries=2, delay=3):
            cad_infra_fail(page, "could not load the CAD search page")
            return {}

        if not cad_search(page, search_term):
            cad_infra_fail(page, f"could not find/use the search input for '{search_term}'")
            return {}

        cad_infra_ok()

        results_text = page.locator("body").inner_text()
        if "0 of 0" in results_text or "no results" in results_text.lower():
            log.info(f"  CAD: No results for '{search_term}'")
            return {}

        house_num         = street.split()[0] if street.split() else ""
        matched_row       = None
        result_owner_name = ""
        result_appraised  = ""

        def try_match_rows(rows):
            nonlocal matched_row, result_owner_name, result_appraised
            for row in rows:
                cells = row.locator("td").all()
                if len(cells) < 7:
                    continue
                try:
                    address_cell = cells[4].inner_text().strip().upper()
                    if not (address_cell.startswith(house_num + " ") or
                            address_cell.startswith(house_num + ",")):
                        continue

                    owner_cell = cells[6].inner_text().strip() if len(cells) > 6 else ""
                    appr_cell  = cells[8].inner_text().strip() if len(cells) > 8 else ""

                    if not owner_cell or owner_cell.lower() in {"view details", "view map", ""}:
                        owner_cell = cells[5].inner_text().strip() if len(cells) > 5 else ""

                    if is_llc_owner(owner_cell.upper()):
                        log.info(f"  CAD: LLC owner '{owner_cell}' — skipping")
                        return "LLC"

                    matched_row       = row
                    result_owner_name = owner_cell
                    result_appraised  = re.sub(r"[$,]", "", appr_cell).strip()
                    return "FOUND"
                except Exception:
                    continue
            return "NONE"

        rows   = page.locator("table tr").all()
        status = try_match_rows(rows)

        if status == "LLC":
            return None

        if status == "NONE":
            street_words = street.split()
            if len(street_words) >= 2:
                fallback_term = f"{street_words[0]} {street_words[1]}"
                if fallback_term != search_term:
                    log.info(f"  CAD: No match, trying fallback '{fallback_term}'")
                    try:
                        if goto_with_retry(page, CAD_SEARCH_URL, retries=2, delay=3):
                            cad_search(page, fallback_term)
                        fb_status = try_match_rows(page.locator("table tr").all())
                        if fb_status == "LLC":
                            return None
                    except Exception as fe:
                        log.warning(f"  CAD: fallback search failed: {fe}")

        if not matched_row:
            log.info(f"  CAD: No address match for house number {house_num}")
            return {}

        if result_appraised:
            try:
                appr_num = float(re.sub(r"[^\d.]", "", result_appraised))
                if appr_num < MIN_APPRAISAL:
                    log.info(
                        f"  CAD: Appraised ${appr_num:,.0f} below "
                        f"${MIN_APPRAISAL:,} minimum — skipping: {street}"
                    )
                    return None
            except Exception:
                pass

        detail_link = matched_row.locator("a:has-text('View Details')")
        if detail_link.count() == 0:
            log.warning("  CAD: No View Details link found")
            return {}

        detail_link.first.click()
        page.wait_for_load_state("networkidle", timeout=30000)
        time.sleep(2)

        detail_text = page.locator("body").inner_text()
        owner_name  = result_owner_name

        mailing_address = ""
        mail_block = re.search(
            r"Mailing Address:(.*?)(?:Exemptions:|\Z)", detail_text, re.DOTALL
        )
        if mail_block:
            block = mail_block.group(1)
            street_match = re.search(
                r"(?:^|\n)\s*(\d+\s+[^\n%]+?)(?:\s{3,}%|\n|$)", block
            )
            city_match = re.search(
                r"(?:^|\n)\s*([A-Z]+(?:\s+[A-Z]+){0,2},\s*TX\s+\d{5}[-\d]*)",
                block, re.MULTILINE,
            )
            if street_match and city_match:
                mailing_address = (
                    f"{street_match.group(1).strip()}, {city_match.group(1).strip()}"
                )
            elif street_match:
                mailing_address = street_match.group(1).strip()
            elif city_match:
                mailing_address = f"{street.title()}, {city_match.group(1).strip()}"

        appraised_value = result_appraised

        last_sale_date = ""
        try:
            for selector in ["text=Deed History", "text=Deed History - (Last 3"]:
                try:
                    hdr = page.locator(selector).first
                    if hdr.count() > 0:
                        hdr.click()
                        time.sleep(1.5)
                        break
                except Exception:
                    pass

            expanded_text = page.locator("body").inner_text()
            deed_match = re.search(r"Deed Date.+?\n(.{0,300})", expanded_text, re.DOTALL)
            if deed_match:
                for m in re.finditer(r"(\d{1,2}/\d{1,2}/\d{4})", deed_match.group(1)):
                    candidate = m.group(1)
                    try:
                        dt = datetime.strptime(candidate, "%m/%d/%Y")
                        if dt.year < datetime.now().year:
                            last_sale_date = candidate
                            break
                    except Exception:
                        pass
        except Exception as de:
            log.warning(f"  CAD: deed date extraction failed: {de}")

        property_type = ""
        prop_match = re.search(r"Property Use Description:\s*([^\n]+)", detail_text)
        if prop_match:
            property_type = prop_match.group(1).strip()

        if property_type and "single family" not in property_type.lower():
            log.info(f"  CAD: Non-SF '{property_type}' — skipping: {street}")
            return None

        log.info(
            f"  CAD: {owner_name} | {mailing_address} | "
            f"${appraised_value} | Last sale: {last_sale_date} | {property_type}"
        )

        return {
            "owner_name":      owner_name,
            "mailing_address": mailing_address,
            "appraised_value": appraised_value,
            "last_sale_date":  last_sale_date,
            "property_type":   property_type,
        }

    except Exception as e:
        log.warning(f"  CAD lookup failed for '{street}': {e}")
        return {}


# ─────────────────────────────────────────────
# Google Sheets helpers
# ─────────────────────────────────────────────

def get_workbook():
    scopes = [
        "https://www.googleapis.com/auth/spreadsheets",
        "https://www.googleapis.com/auth/drive",
    ]
    creds = Credentials.from_service_account_file(CREDENTIALS_FILE, scopes=scopes)
    return gspread.authorize(creds).open_by_key(SHEET_ID)


def get_main_sheet(wb):
    return wb.worksheet(SHEET_TAB)


def get_refile_log(wb):
    try:
        return wb.worksheet(REFILE_TAB)
    except Exception:
        log.info("  Creating 'Refile Log' tab...")
        relog = wb.add_worksheet(title=REFILE_TAB, rows=1000, cols=10)
        relog.append_row([
            "Date Detected", "Address",
            "Old Recorded Date", "New Recorded Date",
            "Old Auction Date",  "New Auction Date",
            "DK Status", "Action Taken",
        ])
        return relog


def ensure_backfill_columns(sheet):
    """Make sure columns Z (Backfill Tries) and AA (Last Backfill) exist."""
    try:
        if sheet.col_count < 27:
            sheet.add_cols(27 - sheet.col_count)
        hdr = sheet.row_values(1)
        if cell_at(hdr, 25) == "" or cell_at(hdr, 26) == "":
            sheet.update(range_name="Z1:AA1",
                         values=[["Backfill Tries", "Last Backfill"]])
            log.info("  Added headers Z1 'Backfill Tries' and AA1 'Last Backfill'")
    except Exception as e:
        log.warning(f"  Could not prepare backfill columns: {e}")


def get_existing_data(sheet):
    rows      = sheet.get_all_values()
    existing  = {}
    all_dates = []

    for i, row in enumerate(rows[1:], start=2):
        street = cell_at(row, 0).upper()
        if not street:
            continue
        zip_          = cell_at(row, 3)
        recorded_date = cell_at(row, 4)
        auction_date  = cell_at(row, 5)
        dk_status     = cell_at(row, 8).upper()

        existing[match_key(street, zip_)] = {
            "row_index":     i,
            "dk_status":     dk_status,
            "recorded_date": recorded_date,
            "auction_date":  auction_date,
        }

        d = parse_date(recorded_date)
        if d:
            all_dates.append(d)

    most_recent = max(all_dates) if all_dates else None
    return existing, most_recent


def log_refile(refile_sheet, address, old_rec, new_rec,
               old_auction, new_auction, dk_status, action):
    refile_sheet.append_row([
        datetime.now().strftime("%m/%d/%Y"),
        address, old_rec, new_rec,
        old_auction, new_auction, dk_status, action,
    ])
    time.sleep(1)


def build_row(address, recorded_date, sale_date, bexar_id, cad_data):
    """
    Build the 24-column row list (A through X).
    G (trustee) and S-X (phone/email/equity/AVM/loan/potential) are left blank
    so every column keeps its position.
    """
    street, city, state, zip_ = parse_address(address)
    cad_match = "YES" if cad_data.get("owner_name") else "NO"

    return [
        street,                               # A
        city,                                 # B
        state,                                # C
        zip_,                                 # D
        recorded_date,                        # E
        sale_date,                            # F
        "",                                   # G  (trustee — no longer filled)
        "Active",                             # H
        "",                                   # I  DK Status
        bexar_id,                             # J  Internal BEXAR ID
        cad_data.get("owner_name", ""),       # K
        cad_data.get("mailing_address", ""),  # L
        cad_data.get("appraised_value", ""),  # M
        cad_data.get("last_sale_date", ""),   # N
        "",                                   # O  Owner Type
        cad_data.get("property_type", ""),    # P
        str(days_until_auction(sale_date)),   # Q  Days Until Auction
        cad_match,                            # R  CAD Match
        "",                                   # S  Seller Phone
        "",                                   # T  Seller Email
        "",                                   # U  Estimated Equity %
        "",                                   # V  Estimated Value
        "",                                   # W  Loan Balance
        "",                                   # X  Potential
    ]


def row_to_webhook_payload(row):
    return {
        "street":             row[0],
        "city":               row[1],
        "state":              row[2],
        "zip":                row[3],
        "recorded_date":      row[4],
        "sale_date":          row[5],
        "status":             row[7],
        "dk_status":          row[8],
        "bexar_id":           row[9],
        "owner_name":         row[10],
        "mailing_address":    row[11],
        "appraised_value":    row[12],
        "last_sale_date":     row[13],
        "property_type":      row[15],
        "days_until_auction": row[16],
        "cad_match":          row[17],
        "seller_phone":       row[18],
        "seller_email":       row[19],
        "equity_pct":         row[20],
        "avm_value":          row[21],
        "loan_balance":       row[22],
        "potential":          row[23],
    }


def append_row(sheet, address, recorded_date, sale_date, bexar_id, cad_data):
    row = build_row(address, recorded_date, sale_date, bexar_id, cad_data)
    to_write = row
    if not cad_data.get("owner_name"):
        # CAD missed: stamp Z/AA so the backfill waits until tomorrow to re-try
        to_write = row + ["", "0", datetime.now().strftime("%m/%d/%Y")]
    sheet.append_row(to_write, value_input_option="USER_ENTERED")
    log.info(
        f"  New row: {row[0]} | {recorded_date} | {row[9]} | "
        f"owner={row[10] or 'none'} | CAD match={row[17]}"
    )
    time.sleep(2)
    ping_zapier(row_to_webhook_payload(row))


def reset_dead_row(sheet, row_index, address, recorded_date, sale_date,
                   bexar_id, cad_data):
    row = build_row(address, recorded_date, sale_date, bexar_id, cad_data)
    sheet.batch_update(
        [
            {"range": f"A{row_index}:X{row_index}", "values": [row]},
            # fresh start for the backfill counter
            {"range": f"Z{row_index}:AA{row_index}",
             "values": [["0", datetime.now().strftime("%m/%d/%Y")]]},
        ],
        value_input_option="USER_ENTERED",
    )
    log.info(f"  Reset DEAD row {row_index}: {row[0]} | {recorded_date} | {row[9]}")
    time.sleep(2)
    ping_zapier(row_to_webhook_payload(row))


def update_dates_only(sheet, row_index, recorded_date, sale_date):
    sheet.update_cell(row_index, 5, recorded_date)
    time.sleep(1)
    sheet.update_cell(row_index, 6, sale_date)
    time.sleep(1)
    dua = str(days_until_auction(sale_date))
    sheet.update_cell(row_index, 17, dua)
    time.sleep(1)
    log.info(f"  Updated dates row {row_index}: {recorded_date} / {sale_date}")


def update_dates_and_reset_dk(sheet, row_index, recorded_date, sale_date):
    sheet.update_cell(row_index, 5, recorded_date)
    time.sleep(1)
    sheet.update_cell(row_index, 6, sale_date)
    time.sleep(1)
    sheet.update_cell(row_index, 9, "DK1")
    time.sleep(1)
    dua = str(days_until_auction(sale_date))
    sheet.update_cell(row_index, 17, dua)
    time.sleep(1)
    log.info(f"  Updated dates + reset DK1 row {row_index}: {recorded_date} / {sale_date}")


# ─────────────────────────────────────────────
# CAD backfill: re-try rows where CAD Match = NO
# ─────────────────────────────────────────────

def backfill_cad(sheet, refile_sheet, cad_page):
    stats = {
        "candidates": 0, "processed": 0, "filled": 0,
        "still_missing": 0, "disqualified": 0, "deferred": 0, "exhausted": 0,
    }

    if CAD_STATE["disabled"]:
        log.error("BACKFILL skipped: CAD circuit breaker is already open this run.")
        return stats

    rows  = sheet.get_all_values()
    today = datetime.now().date()

    candidates = []
    exhausted  = []

    for i, row in enumerate(rows[1:], start=2):
        street = cell_at(row, 0).upper()
        if not street:
            continue
        if cell_at(row, 17).upper() != "NO":        # R: CAD Match
            continue
        dk = cell_at(row, 8).upper()                 # I: DK Status
        if dk == "DEAD":
            continue
        auction_str = cell_at(row, 5)                # F: Auction date
        auction     = parse_date(auction_str)
        if auction and auction.date() < today:
            continue                                 # auction already happened

        tries_raw = cell_at(row, 25)                 # Z: Backfill Tries
        tries     = int(tries_raw) if tries_raw.isdigit() else 0
        if tries >= MAX_BACKFILL_TRIES:
            exhausted.append(street)
            continue

        last_try = parse_date(cell_at(row, 26))      # AA: Last Backfill
        if last_try and last_try.date() == today:
            continue                                 # already tried today

        candidates.append({
            "row_index":   i,
            "row":         row,
            "street":      street,
            "dk":          dk,
            "rec":         cell_at(row, 4),
            "auction":     auction,
            "auction_str": auction_str,
            "tries":       tries,
        })

    candidates.sort(key=lambda c: (c["auction"] is None, c["auction"] or datetime.max))
    stats["candidates"] = len(candidates)
    stats["exhausted"]  = len(exhausted)

    log.info("=" * 60)
    log.info(
        f"BACKFILL: {len(candidates)} row(s) need CAD data "
        f"(doing up to {MAX_BACKFILL_PER_RUN} this run, soonest auction first)"
    )
    log.info("=" * 60)

    batch = candidates[:MAX_BACKFILL_PER_RUN]

    for n, c in enumerate(batch, start=1):
        if CAD_STATE["disabled"]:
            log.error("BACKFILL stopping early: CAD circuit breaker opened.")
            break

        row_idx = c["row_index"]
        street  = c["street"]
        row     = c["row"]
        log.info(f"BACKFILL [{n}/{len(batch)}] row {row_idx}: {street}")

        cad_data = cad_lookup(cad_page, street)

        if CAD_STATE["last_call_infra_fail"]:
            # The CAD site had a problem, not this address. Don't burn a try.
            continue

        stamp   = datetime.now().strftime("%m/%d/%Y")
        updates = []

        if cad_data is None:
            # Disqualified: LLC / non-single-family / below minimum value
            if c["dk"] == "":
                updates.append({"range": f"I{row_idx}", "values": [["DEAD"]]})
                action = "Backfill: CAD says LLC/non-SF/below min value — marked DEAD"
            else:
                action = (f"Backfill: CAD says LLC/non-SF/below min value — "
                          f"DK status left as {c['dk']}")
            updates.append({"range": f"Z{row_idx}:AA{row_idx}",
                            "values": [[str(MAX_BACKFILL_TRIES), stamp]]})
            try:
                log_refile(refile_sheet, street, c["rec"], c["rec"],
                           c["auction_str"], c["auction_str"], c["dk"], action)
            except Exception as e:
                log.warning(f"  Refile log write failed: {e}")
            log.info(f"  BACKFILL: {action}")
            stats["disqualified"] += 1

        elif cad_data == {}:
            updates.append({"range": f"Z{row_idx}:AA{row_idx}",
                            "values": [[str(c["tries"] + 1), stamp]]})
            log.info(f"  BACKFILL: still no CAD data (try {c['tries'] + 1}/{MAX_BACKFILL_TRIES})")
            stats["still_missing"] += 1

        else:
            # Fill ONLY blank cells. Never overwrite anything already there.
            fields = [
                ("owner_name",      10, "K"),
                ("mailing_address", 11, "L"),
                ("appraised_value", 12, "M"),
                ("last_sale_date",  13, "N"),
                ("property_type",   15, "P"),
            ]
            filled = []
            for key, idx, letter in fields:
                new_val = cad_data.get(key, "")
                if new_val and not cell_at(row, idx):
                    updates.append({"range": f"{letter}{row_idx}", "values": [[new_val]]})
                    filled.append(key)
            if cad_data.get("owner_name"):
                updates.append({"range": f"R{row_idx}", "values": [["YES"]]})
            updates.append({"range": f"Z{row_idx}:AA{row_idx}",
                            "values": [[str(c["tries"] + 1), stamp]]})
            if cad_data.get("owner_name"):
                log.info(f"  BACKFILL: filled {', '.join(filled) or 'nothing new'} — CAD Match -> YES")
                stats["filled"] += 1
            else:
                log.info("  BACKFILL: CAD returned no owner name — leaving CAD Match as NO")
                stats["still_missing"] += 1

        stats["processed"] += 1

        if updates:
            try:
                sheet.batch_update(updates, value_input_option="USER_ENTERED")
            except Exception as e:
                log.warning(f"  BACKFILL: sheet write failed for row {row_idx}: {e}")
            time.sleep(2)

    stats["deferred"] = stats["candidates"] - stats["processed"]

    log.info("=" * 60)
    log.info(
        f"BACKFILL done. {stats['filled']} filled | "
        f"{stats['still_missing']} still missing | "
        f"{stats['disqualified']} disqualified | "
        f"{stats['deferred']} left for next run | "
        f"{stats['exhausted']} gave up after {MAX_BACKFILL_TRIES} tries"
    )
    if exhausted:
        log.warning(
            f"  Needs manual review ({MAX_BACKFILL_TRIES} failed tries): "
            f"{', '.join(exhausted[:20])}"
            f"{' ...' if len(exhausted) > 20 else ''}"
        )
    log.info("=" * 60)
    return stats


# ─────────────────────────────────────────────
# Foreclosure scraper
# ─────────────────────────────────────────────

def scrape_page_with_retry(page, url, max_retries=3, page_num=1):
    for attempt in range(1, max_retries + 1):
        if not goto_with_retry(page, url):
            return []

        # Give the results table a chance to render before we count rows
        try:
            page.wait_for_selector("table tbody tr", timeout=15000)
        except Exception:
            pass
        time.sleep(3)

        rows      = page.locator("table tbody tr").all()
        data_rows = [r for r in rows
                     if re.search(r"\d{1,2}/\d{1,2}/\d{4}", r.inner_text())]
        if data_rows:
            return rows

        # ── Diagnostics: what did the site actually give us? ──
        try:
            body = page.locator("body").inner_text()[:500].replace("\n", " | ")
            log.warning(
                f"  DIAG url={page.url} | title={page.title()} | tr_count={len(rows)}"
            )
            log.warning(f"  DIAG body: {body}")
            page.screenshot(
                path=f"debug_page{page_num}_attempt{attempt}.png", full_page=True
            )
        except Exception as e:
            log.warning(f"  DIAG failed: {e}")
        # ──────────────────────────────────────────────────────

        log.warning(f"  0 data rows on attempt {attempt}/{max_retries} — retrying in 10s...")
        time.sleep(10)
    log.error("  Page returned 0 rows after all retries.")
    return []


def click_next_page(page):
    """
    Advance to the next results page by clicking the Next button, like a human.
    Returns the new rows, or [] if it couldn't advance.
    """
    def get_data_rows():
        rows = page.locator("table tbody tr").all()
        return [r for r in rows if re.search(r"\d{1,2}/\d{1,2}/\d{4}", r.inner_text())]

    try:
        prev_first = get_data_rows()[0].inner_text()
    except Exception:
        prev_first = ""

    selectors = [
        "button[aria-label*='next' i]",
        "a[aria-label*='next' i]",
        "button[title*='next' i]",
        "button:has-text('Next')",
        "a:has-text('Next')",
    ]
    for sel in selectors:
        try:
            btn = page.locator(sel).first
            if btn.count() == 0 or not btn.is_enabled():
                continue
            btn.scroll_into_view_if_needed()
            btn.click()
            for _ in range(25):
                time.sleep(1)
                dr = get_data_rows()
                if dr and dr[0].inner_text() != prev_first:
                    log.info(f"  Next page loaded by clicking '{sel}'")
                    return page.locator("table tbody tr").all()
            log.warning(f"  Clicked '{sel}' but the rows never changed")
        except Exception as e:
            log.warning(f"  Next click via '{sel}' failed: {e}")

    # Couldn't find/use a Next button: log what buttons exist so we can pick the right selector
    try:
        labels = []
        for b in page.locator("button, a[role='button']").all()[:40]:
            labels.append(
                f"[{(b.get_attribute('aria-label') or '').strip()}|{b.inner_text().strip()[:20]}]"
            )
        log.warning(f"  DIAG buttons on page: {' '.join(labels)}")
    except Exception as e:
        log.warning(f"  DIAG button listing failed: {e}")
    return []


def scrape_foreclosures(most_recent_date):
    """
    Returns (results, incomplete).
    incomplete=True means a results page failed before we reached the stop date,
    so some newer filings may be missing from this run.
    """
    results     = []
    done        = False
    incomplete  = False
    hard_cutoff = datetime.now() - timedelta(days=MAX_DAYS_BACK)
    if most_recent_date:
        most_recent_date = most_recent_date - timedelta(days=1)
    stop_date = max(most_recent_date, hard_cutoff) if most_recent_date else hard_cutoff
    log.info(f"Stop date: {stop_date.strftime('%m/%d/%Y')} (1 day lookback applied)")

    with sync_playwright() as p:
        browser = launch_browser(p, use_proxy=True)
        context = new_context(browser)
        page    = context.new_page()

        def log_bad_response(resp):
            try:
                if resp.status >= 400 and "publicsearch.us" in resp.url:
                    log.warning(f"  DIAG HTTP {resp.status} <- {resp.url[:160]}")
                    if resp.status == 403:
                        COUNTY_STATE["blocked"] = True
            except Exception:
                pass
        page.on("response", log_bad_response)

        offset   = 0
        page_num = 1

        while not done:
            url  = BASE_URL.format(offset=offset)
            log.info(f"Loading page {page_num} (offset={offset})...")
            if page_num == 1:
                rows = scrape_page_with_retry(page, url, page_num=page_num)
            else:
                rows = click_next_page(page)
                if not rows:
                    log.warning("  Next-button paging failed — falling back to direct URL")
                    rows = scrape_page_with_retry(page, url, page_num=page_num)
            if not rows:
                log.error(f"  Giving up on page {page_num} after retries.")
                incomplete = True
                break

            data_rows = 0
            for row in rows:
                try:
                    cells     = row.locator("td").all()
                    cell_text = [c.inner_text().strip() for c in cells]

                    dates = [v for v in cell_text
                             if re.match(r"\d{1,2}/\d{1,2}/\d{4}", v)]
                    if not dates:
                        continue

                    data_rows    += 1
                    recorded_date = dates[0]
                    sale_date     = dates[1] if len(dates) >= 2 else ""

                    rec_dt = parse_date(recorded_date)
                    if rec_dt and rec_dt < stop_date:
                        log.info(f"  {recorded_date} < stop date — stopping.")
                        done = True
                        break

                    address = ""
                    for val in reversed(cell_text):
                        if val and re.search(r"\d+\s+\w+", val):
                            address = val
                            break

                    if address:
                        results.append({
                            "address":       address,
                            "recorded_date": recorded_date,
                            "sale_date":     sale_date,
                        })

                except Exception as e:
                    log.warning(f"  Row error: {e}")

            log.info(f"  Data rows this page: {data_rows}")
            if done or data_rows == 0:
                break
            if data_rows < 50:
                log.info("  Last page reached.")
                break
            offset   += 50
            page_num += 1
            log.info(f"  Pausing {PAGE_DELAY_SECONDS}s before next page...")
            time.sleep(PAGE_DELAY_SECONDS)

        browser.close()

    return results, incomplete


# ─────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────

DATE_RE = re.compile(r"^\d{1,2}/\d{1,2}/\d{2,4}$")


def norm_date(s):
    """12/9/2026, 12/09/26 -> 12/09/2026 so dates compare cleanly."""
    s = (s or "").strip()
    for fmt in ("%m/%d/%Y", "%m/%d/%y", "%Y-%m-%d"):
        try:
            return datetime.strptime(s, fmt).strftime("%m/%d/%Y")
        except Exception:
            pass
    return s


def get_inbox(wb):
    try:
        ws = wb.worksheet(INBOX_TAB)
        if ws.col_count < 26:
            ws.add_cols(26 - ws.col_count)
        return ws
    except Exception:
        log.info(f"  Creating '{INBOX_TAB}' tab...")
        ws = wb.add_worksheet(title=INBOX_TAB, rows=500, cols=26)
        ws.batch_update([
            {"range": "A1", "values": [["PASTE the county table rows here, starting in A2 (any column order)"]]},
            {"range": "Z1", "values": [["Result (auto)"]]},
        ])
        return ws


def read_inbox(ws):
    """Rows pasted from A onward. Column Z (Result) empty = not processed yet."""
    rows  = ws.get_all_values()
    items = []
    for i, row in enumerate(rows[1:], start=2):
        if cell_at(row, 25):
            continue
        cells = [c.strip() for c in row[:25]]
        if not any(cells):
            continue

        dates = [norm_date(v) for v in cells if DATE_RE.match(v)]
        if len(dates) >= 2:
            d0, d1 = parse_date(dates[0]), parse_date(dates[1])
            if d0 and d1 and d1 < d0:        # pasted in the other order
                dates[0], dates[1] = dates[1], dates[0]

        # The address starts with a house number ("11610 VANCE JACKSON RD, ...").
        # Rows where the county shows NO ADDRESS FOUND can't be used.
        address = ""
        if not any("NO ADDRESS FOUND" in v.upper() for v in cells):
            for val in reversed(cells):
                if val and not DATE_RE.match(val) and re.match(r"^\d+\s+[A-Za-z0-9]", val):
                    address = val
                    break

        items.append({
            "inbox_row":     i,
            "address":       address,
            "recorded_date": dates[0] if dates else "",
            "sale_date":     dates[1] if len(dates) >= 2 else "",
        })
    return items


def process_filing(f, existing, sheet, refile_sheet, cad_page):
    """
    Apply all the rules to one filing. Returns (code, message)
    code is "new", "refile" or "skip".
    """
    street, city, state, zip_ = parse_address(f["address"])
    key = match_key(street, zip_)
    if not key:
        return "skip", "IGNORED: no usable address in this row (NO ADDRESS FOUND?)"
    if not f["recorded_date"]:
        return "skip", "IGNORED: no recorded date found in this row"

    new_rec     = norm_date(f["recorded_date"])
    new_auction = norm_date(f["sale_date"])
    row_data    = existing.get(key)

    if row_data is None:
        base = key.rsplit("|", 1)[0] + "|"
        if key.endswith("|"):
            # this filing has no zip: match a UNIQUE house number + street in the sheet
            matches = [k for k in existing if k.startswith(base)]
            if len(matches) == 1:
                key      = matches[0]
                row_data = existing[key]
        else:
            # the sheet row may have been stored without a zip
            row_data = existing.get(base)
            if row_data is not None:
                key = base

    # ── Already in the sheet ───────────────────────────────
    if row_data is not None:
        if row_data["row_index"] is None:
            log.info(f"  Skip (already added earlier this run): {street}")
            return "skip", "SKIPPED: already added earlier in this run"

        existing_rec     = row_data["recorded_date"]
        existing_auction = row_data["auction_date"]
        dk_status        = row_data["dk_status"]
        row_index        = row_data["row_index"]

        if (norm_date(existing_rec) == new_rec and
                norm_date(existing_auction) == new_auction):
            log.info(f"  Skip (same dates): {street}")
            return "skip", "SKIPPED: already in the sheet (same dates)"

        log.info(
            f"  Refile detected: {street} | "
            f"auction {existing_auction} -> {new_auction} | DK: {dk_status}"
        )

        if dk_status == "DEAD":
            cad_data = cad_lookup(cad_page, street)
            if cad_data is None:
                log.info(f"  Refile: still LLC/non-SF/low-value — keeping DEAD: {street}")
                log_refile(refile_sheet, street, existing_rec, new_rec,
                           existing_auction, new_auction, dk_status,
                           "Kept DEAD — LLC/non-SF/below min value")
                return "skip", "SKIPPED: refile, still LLC/non-SF/low value — kept DEAD"
            bexar_id = generate_bexar_id(street, new_rec)
            reset_dead_row(sheet, row_index, f["address"],
                           new_rec, new_auction, bexar_id, cad_data)
            log_refile(refile_sheet, street, existing_rec, new_rec,
                       existing_auction, new_auction, dk_status,
                       "Reset row — was DEAD, refiled as new lead")
            return "refile", "REFILED: was DEAD, reset as a new lead"

        if dk_status == "STATUS CHECK":
            update_dates_and_reset_dk(sheet, row_index, new_rec, new_auction)
            log_refile(refile_sheet, street, existing_rec, new_rec,
                       existing_auction, new_auction, dk_status,
                       "Updated dates + reset DK status to DK1")
            return "refile", "REFILED: dates updated, DK status reset to DK1"

        update_dates_only(sheet, row_index, new_rec, new_auction)
        log_refile(refile_sheet, street, existing_rec, new_rec,
                   existing_auction, new_auction, dk_status,
                   f"Updated dates only — {dk_status}")
        return "refile", f"REFILED: dates updated (DK status: {dk_status or 'blank'})"

    # ── New lead ───────────────────────────────────────────
    rec_dt = parse_date(new_rec)
    if rec_dt and rec_dt < datetime.now() - timedelta(days=MAX_DAYS_BACK):
        return "skip", f"SKIPPED: recorded more than {MAX_DAYS_BACK} days ago"

    cad_data = cad_lookup(cad_page, street)

    if cad_data is None:
        log.info(f"  Skipped (LLC/non-SF/low-value): {street}")
        return "skip", f"SKIPPED: LLC / not single family / under ${MIN_APPRAISAL:,}"

    if cad_data == {}:
        log.info(f"  CAD miss — creating row with address/dates only; backfill will retry: {street}")

    bexar_id = generate_bexar_id(street, new_rec)
    append_row(sheet, f["address"], new_rec, new_auction, bexar_id, cad_data)
    existing[key] = {
        "row_index":     None,   # appended this run
        "dk_status":     "",
        "recorded_date": new_rec,
        "auction_date":  new_auction,
    }
    msg = "NEW LEAD added"
    if not cad_data.get("owner_name"):
        msg += " (CAD missed — will retry automatically)"
    return "new", msg


def main():
    log.info("=" * 60)
    log.info(f"Bexar County Foreclosure Scraper v25  (mode: {RUN_MODE})")
    log.info("=" * 60)

    problems = []

    try:
        wb           = get_workbook()
        sheet        = get_main_sheet(wb)
        refile_sheet = get_refile_log(wb)

        ensure_backfill_columns(sheet)

        existing, most_recent = get_existing_data(sheet)
        log.info(
            f"Existing records: {len(existing)} | "
            f"Most recent date: {most_recent.strftime('%m/%d/%Y') if most_recent else 'none'}"
        )

        filings    = []
        incomplete = False
        inbox_ws   = None

        if RUN_MODE == "full":
            scraped, incomplete = scrape_foreclosures(most_recent)
            filings += scraped
        if RUN_MODE in ("full", "inbox"):
            inbox_ws    = get_inbox(wb)
            inbox_items = read_inbox(inbox_ws)
            log.info(f"Inbox tab '{INBOX_TAB}': {len(inbox_items)} new row(s) to process")
            filings += inbox_items
        if RUN_MODE == "backfill":
            log.info("Backfill-only mode: skipping county scrape and inbox.")

        log.info(f"Filings to process: {len(filings)}")

        counts = {"new": 0, "refile": 0, "skip": 0}
        marks  = []

        def write_marks():
            """Write results to column Z of the inbox tab (called every 10 rows + at the end)."""
            if not marks or inbox_ws is None:
                return
            try:
                inbox_ws.batch_update(list(marks), value_input_option="USER_ENTERED")
                log.info(f"  Wrote results for {len(marks)} inbox row(s)")
                marks.clear()
            except Exception as e:
                log.warning(f"  Could not write inbox results: {e}")

        with sync_playwright() as p:
            browser  = launch_browser(p, use_proxy=False)
            context  = new_context(browser)
            cad_page = context.new_page()

            try:
                for f in filings:
                    try:
                        code, msg = process_filing(f, existing, sheet, refile_sheet, cad_page)
                    except Exception as e:
                        # leave the inbox row unmarked so the next run tries it again
                        log.warning(f"  Error processing '{f.get('address')}': {e}")
                        continue

                    counts[code] += 1
                    if f.get("inbox_row"):
                        stamp = datetime.now().strftime("%m/%d %I:%M %p")
                        marks.append({"range": f"Z{f['inbox_row']}",
                                      "values": [[f"{msg} — {stamp}"]]})
                        if len(marks) >= 10:
                            write_marks()
                    if code in ("new", "refile"):
                        time.sleep(2)
            finally:
                write_marks()

            log.info("=" * 60)
            log.info(
                f"Filings done. {counts['new']} new | {counts['refile']} refiled | "
                f"{counts['skip']} skipped"
            )
            log.info("=" * 60)

            # ── Backfill: retry every row where CAD Match = NO ──
            backfill_cad(sheet, refile_sheet, cad_page)

            browser.close()

        if incomplete:
            if COUNTY_STATE["blocked"]:
                problems.append(
                    "COUNTY SITE BLOCKED THIS MACHINE (HTTP 403): the county site's bot "
                    "check blocks automated browsers. Use the 'New Filings' tab instead "
                    "(RUN_MODE=inbox)"
                )
            else:
                problems.append(
                    "INCOMPLETE COUNTY SCRAPE: a results page returned 0 rows before the "
                    "stop date was reached, so some recent filings were NOT scraped"
                )
        if CAD_STATE["disabled"]:
            problems.append(
                "CAD SITE UNUSABLE: the CAD search failed repeatedly so CAD data could "
                "not be pulled this run (check the DIAG CAD lines and debug_cad screenshots)"
            )

        if problems:
            raise RuntimeError(" || ".join(problems))

    except Exception as e:
        log.error(f"SCRAPER CRASHED: {e}")
        raise


if __name__ == "__main__":
    main()
