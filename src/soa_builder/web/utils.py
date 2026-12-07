from .errors import MALFORMED_JSON_ERRORS, REMOTE_PAYLOAD_ERRORS
import sqlite3
from typing import Any, Callable, Dict, Iterable, List, Optional
import json
import logging
import os
import re
import requests
import time
from urllib.parse import urlparse, urlunparse
from fastapi import Request
from .caching import CachedResource
from .db import _connect
from .codelist_config import (
    ARM_DATA_ORIGIN_TYPE_CODELIST,
    ARM_TYPE_CODELIST,
    ENCOUNTER_CONTACT_MODE_CODELIST,
    ENCOUNTER_ENVIRONMENTAL_SETTING_CODELIST,
    EPOCH_TYPE_CODELIST,
)

logger = logging.getLogger(__name__)

_CACHE_TTL = int(os.environ.get("SOA_BUILDER_CACHE_TTL", "3600"))
_epoch_type_cache = CachedResource(
    _CACHE_TTL,
    data=None,
    last_status=None,
    last_url=None,
    parent_package_href=None,
)
_HTTP_TIMEOUT = int(os.environ.get("CDISC_REQUEST_TIMEOUT", "15"))

_EPOCH_TYPE_CACHE_TTL = _CACHE_TTL

_ENV_SETTING_CACHE_TTL = _CACHE_TTL
_env_setting_cache = CachedResource(_ENV_SETTING_CACHE_TTL, options=None)

_CONTACT_MODE_CACHE_TTL = _CACHE_TTL
_contact_mode_cache = CachedResource(_CONTACT_MODE_CACHE_TTL, options=None)

_SDTM_CT_CACHE_TTL = _CACHE_TTL
_sdtm_ct_cache = CachedResource(
    _SDTM_CT_CACHE_TTL, slug=None, rows=None, codelist_count=0, last_status=None
)

_CDASH_CT_CACHE_TTL = _CACHE_TTL
_cdash_ct_cache = CachedResource(
    _CDASH_CT_CACHE_TTL, slug=None, rows=None, codelist_count=0, last_status=None
)

_DEFINE_XML_CT_CACHE_TTL = _CACHE_TTL
_define_xml_ct_cache = CachedResource(
    _DEFINE_XML_CT_CACHE_TTL, slug=None, rows=None, codelist_count=0, last_status=None
)

_PROTOCOL_CT_CACHE_TTL = _CACHE_TTL
_protocol_ct_cache = CachedResource(
    _PROTOCOL_CT_CACHE_TTL, slug=None, rows=None, codelist_count=0, last_status=None
)

_DDF_CT_CACHE_TTL = _CACHE_TTL
_ddf_ct_cache = CachedResource(
    _DDF_CT_CACHE_TTL, slug=None, rows=None, codelist_count=0, last_status=None
)


# Constants for the helper function
_ISO_DURATION_RE = re.compile(
    r"^P"  # starts with 'P'
    r"(?:(?P<years>\d+)Y)?"  # years
    r"(?:(?P<months>\d+)M)?"  # months (date part)
    r"(?:(?P<weeks>\d+)W)?"  # weeks
    r"(?:(?P<days>\d+)D)?"  # days
    r"(?:T"  # time part
    r"(?:(?P<hours>\d+)H)?"
    r"(?:(?P<minutes>\d+)M)?"
    r"(?:(?P<seconds>\d+)S)?"
    r")?$"
)


# USDM JSON generator helper


def redirect_url_from_referer(request: Request, fallback: str) -> str:
    """Return the Referer URL if it's a same-origin /ui/ path, else fallback."""
    referer = request.headers.get("referer", "")
    if referer:
        parsed = urlparse(referer)
        base = urlparse(str(request.base_url))
        if parsed.netloc == base.netloc and parsed.path.startswith("/ui/"):
            return urlunparse(("", "", parsed.path, "", parsed.query, parsed.fragment))
    return fallback


# Helper function to convert ISO-8601 duration/period strings
# to days, using these common approximations for years and months
"""
    1 year = 365 days
    1 month = 30 days
    1 week = 7 days
    1 hour = 1/24 day
    1 minute = 1/(24*60) day
    1 second = 1/(24*3600) day
"""


def iso_duration_to_days(iso_duration: str) -> float:
    """
    Convert an ISO-8601 duration (e.g. 'P1D', 'P2W', 'P1Y2M3D', 'P1DT12H')
    into a number of days (float).

    Uses approximations: 1Y=365d, 1M=30d.
    Returns:
        float: Number of days represented by the duration.
        None: If the input is empty or not a valid ISO-8601 duration string.
    """
    if not iso_duration:
        return None

    # A leading "-" (e.g. -P14D, before the anchor visit) negates the
    # whole duration; the regex itself only matches the unsigned part.
    sign = 1
    if iso_duration.startswith("-"):
        sign = -1
        iso_duration = iso_duration[1:]

    m = _ISO_DURATION_RE.match(iso_duration)
    if not m:
        return None

    parts = {k: int(v) if v is not None else 0 for k, v in m.groupdict().items()}

    days = 0.0
    days += parts["years"] * 365
    days += parts["months"] * 30
    days += parts["weeks"] * 7
    days += parts["days"]
    days += parts["hours"] / 24.0
    days += parts["minutes"] / (24.0 * 60.0)
    days += parts["seconds"] / (24.0 * 3600.0)

    return sign * days


def format_study_day(days: Optional[float]) -> str:
    """Format a day count for the matrix's Study Day row.

    Whole days show without a decimal (-14.0 -> "-14", 0.0 -> "0").
    A part day, from an hour or minute duration, keeps up to two
    decimals (1.5 -> "1.5"). None (no timing) gives "".
    """
    if days is None:
        return ""
    if float(days).is_integer():
        return str(int(days))
    return f"{days:.2f}".rstrip("0").rstrip(".")


def _nz(s: Optional[str]) -> Optional[str]:
    s = (s or "").strip()
    return s or None


# Value of a "keep the current value" <option>. An edit row whose stored
# value is not among a dropdown's options (its terms could not be
# loaded, say) selects this option, and read_form_fields drops a field
# sent with it, so saving the row leaves that value unchanged.
KEEP_CURRENT = "__keep_current__"


async def read_form_fields(request: Any, names: Iterable[str]) -> Dict[str, str]:
    """Return the named fields the posted form actually sent.

    Use this instead of ``Form(None)`` parameters on edit routes whose
    update function reads ``None`` as "keep the current value".
    FastAPI turns an empty form value into ``None``, so with
    ``Form(None)`` choosing a "-- Select ... --" option or blanking a
    field could never clear it. Here a field sent empty comes back as
    ``""`` (the update then stores NULL) and a field not sent is
    absent from the result (the update leaves it unchanged). A field
    sent as KEEP_CURRENT is treated as not sent.
    """
    form = await request.form()
    return {
        name: str(form[name])
        for name in names
        if name in form and form[name] != KEEP_CURRENT
    }


def get_cdisc_api_key():
    return os.environ.get("CDISC_API_KEY")


def get_cdisc_crf_api_key():
    """Return the API key for the CDISC Library CRF Specializations API.

    Falls back to `CDISC_API_KEY` when `CDISC_CRF_API_KEY` is unset,
    since the CRF Specializations API may share credentials with the
    main CDISC Library API in some environments.
    """
    return os.environ.get("CDISC_CRF_API_KEY") or os.environ.get("CDISC_API_KEY")


def get_cdisc_crf_subscription_key():
    """Return the subscription key for the CDISC Library CRF API.

    Falls back to `CDISC_SUBSCRIPTION_KEY` when
    `CDISC_CRF_SUBSCRIPTION_KEY` is unset.
    """
    return os.environ.get("CDISC_CRF_SUBSCRIPTION_KEY") or os.environ.get(
        "CDISC_SUBSCRIPTION_KEY"
    )


def get_concepts_override():
    return os.environ.get("CDISC_CONCEPTS_JSON")


def load_epoch_type_options(force: bool = False) -> list[str]:
    """Fetch Epoch Type options from CDISC Library API codelist C99079.

    Parses _links.terms[].submissionValue and returns a sorted, deduplicated list.
    Uses env `CDISC_SUBSCRIPTION_KEY` and `_get_cdisc_api_key`-style headers when available.
    Note: This module does not import app helpers; callers should provide headers if overriding.
    """
    now = time.time()
    if (
        not force
        and _epoch_type_cache["data"]
        and now - _epoch_type_cache["fetched_at"] < _EPOCH_TYPE_CACHE_TTL
    ):
        return _epoch_type_cache["data"] or []
    # Use only the specified CDISC Library endpoint (per user requirement)
    url = (
        "https://library.cdisc.org/api/mdr/ct/packages/"
        f"sdtmct-2025-09-26/codelists/{EPOCH_TYPE_CODELIST}"
    )
    headers: dict[str, str] = {"Accept": "application/json"}
    subscription_key = os.environ.get("CDISC_SUBSCRIPTION_KEY")
    api_key = os.environ.get("CDISC_API_KEY") or os.environ.get(
        "CDISC_SUBSCRIPTION_KEY"
    )
    unified_key = subscription_key or api_key
    if unified_key:
        headers["Ocp-Apim-Subscription-Key"] = unified_key
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
        headers["api-key"] = api_key
    try:
        values: list[str] = []
        last_status = None
        _epoch_type_cache.update(last_url=url, last_error=None)
        resp = requests.get(url, headers=headers, timeout=_HTTP_TIMEOUT)
        last_status = resp.status_code
        if resp.status_code != 200:
            data = {}
            top_terms = []
        else:
            data = resp.json() or {}
            # Preferred structure: top-level 'terms' list
            top_terms = []
            if isinstance(data, dict) and isinstance(data.get("terms"), list):
                top_terms = data.get("terms") or []
            elif isinstance(data, list):
                top_terms = data
            else:
                # HAL-style fallbacks
                embedded_terms = []
                if isinstance(data.get("_embedded"), dict):
                    embedded_terms = data.get("_embedded", {}).get("terms", []) or []
                link_terms = data.get("_links", {}).get("terms", []) or []
                top_terms = embedded_terms or link_terms
            # Capture parent package href if present
            try:
                if isinstance(data, dict):
                    pph = data.get("_links", {}).get("parentPackage", {}).get("href")
                    if pph:
                        _epoch_type_cache["parent_package_href"] = str(pph)
            except (AttributeError, TypeError):
                pass
            # Collect embedded submissionValue
            for t in top_terms:
                if not isinstance(t, dict):
                    continue
                sv = t.get("submissionValue") or t.get("cdisc_submission_value")
                if sv and str(sv).strip():
                    values.append(str(sv).strip())
            # If still none and we have term links, follow them
            if not values:
                for t in top_terms:
                    href = None
                    if isinstance(t, dict):
                        href = t.get("href") or t.get("_href")
                    if not href:
                        continue
                    try:
                        _epoch_type_cache.update(last_url=href)
                        term_resp = requests.get(
                            href, headers=headers, timeout=_HTTP_TIMEOUT
                        )
                        if term_resp.status_code == 200:
                            term_json = term_resp.json() or {}
                            sv = term_json.get("submissionValue") or term_json.get(
                                "cdisc_submission_value"
                            )
                            if sv and str(sv).strip():
                                values.append(str(sv).strip())
                    except REMOTE_PAYLOAD_ERRORS:
                        continue
        # Single endpoint only; no loop/break
        result = sorted(list(dict.fromkeys(values)))
        _epoch_type_cache.update(data=result, fetched_at=now, last_status=last_status)
        return result
    except REMOTE_PAYLOAD_ERRORS as e:
        _epoch_type_cache.update(data=[], fetched_at=now, last_error=str(e))
        return []


# Function for creating {code: submission_value} for Arm type selector
def load_arm_type_map() -> Dict[str, str]:
    """Fetch Arm Type (C174222) term mapping from CDISC Library Protocol CT."""
    return get_protocol_ct_codelist_map(ARM_TYPE_CODELIST)


# Function for creating {code: submission_value} for Arm dataOriginType selector
def load_arm_data_origin_type_map() -> Dict[str, str]:
    """Fetch Arm Data Origin Type (C188727) mapping from CDISC Library DDF CT."""
    return get_ddf_ct_codelist_map(ARM_DATA_ORIGIN_TYPE_CODELIST)


def load_epoch_type_map(force: bool = False) -> Dict[str, str]:
    """Fetch Epoch Type term mapping from CDISC Library API for C99079.

    Returns a dict of {term_code: submissionValue}. This enables UI preselection
    by mapping stored epoch.type code_uid -> code -> submissionValue.
    """
    now = time.time()
    # Simple TTL cache to avoid repeated remote calls
    if not force and isinstance(_epoch_type_cache.get("_map"), dict):
        cached_map = _epoch_type_cache.get("_map") or {}
        fetched = _epoch_type_cache.get("_map_fetched_at") or 0
        if cached_map and now - fetched < _EPOCH_TYPE_CACHE_TTL:
            return cached_map

    # Use only the specified CDISC Library endpoint (per user requirement)
    headers: dict[str, str] = {"Accept": "application/json"}
    subscription_key = os.environ.get("CDISC_SUBSCRIPTION_KEY")
    api_key = os.environ.get("CDISC_API_KEY") or os.environ.get(
        "CDISC_SUBSCRIPTION_KEY"
    )
    unified_key = subscription_key or api_key
    if unified_key:
        headers["Ocp-Apim-Subscription-Key"] = unified_key
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
        headers["api-key"] = api_key

    url = (
        "https://library.cdisc.org/api/mdr/ct/packages/"
        f"sdtmct-2025-09-26/codelists/{EPOCH_TYPE_CODELIST}"
    )
    code_to_submission: Dict[str, str] = {}
    last_status = None
    try:
        _epoch_type_cache.update(last_url=url, last_error=None)
        resp = requests.get(url, headers=headers, timeout=_HTTP_TIMEOUT)
        last_status = resp.status_code
        if resp.status_code != 200:
            data = {}
            terms = []
        else:
            data = resp.json() or {}
            # Preferred structure: top-level 'terms' list
            terms: List[dict] = []
            if isinstance(data, dict) and isinstance(data.get("terms"), list):
                terms = data.get("terms") or []
            elif isinstance(data, list):
                terms = data
            else:
                # HAL-style fallback
                terms = data.get("_links", {}).get("terms", []) or []
            # Capture parent package href if present
            try:
                if isinstance(data, dict):
                    pph = data.get("_links", {}).get("parentPackage", {}).get("href")
                    if pph:
                        _epoch_type_cache["parent_package_href"] = str(pph)
            except (AttributeError, TypeError):
                pass
            for t in terms:
                if not isinstance(t, dict):
                    continue
                # CDISC Library returns conceptId + submissionValue in this package endpoint
                code = t.get("conceptId") or t.get("code") or t.get("termCode")
                sub = t.get("submissionValue") or t.get("cdisc_submission_value")
                if code and sub:
                    code_to_submission[str(code)] = str(sub).strip()
                    continue
                href = t.get("href") or t.get("_href")
                if not href:
                    # HAL style: try _links.self.href
                    linkself = t.get("_links", {}).get("self", {})
                    href = linkself.get("href") if isinstance(linkself, dict) else None
                if href:
                    try:
                        _epoch_type_cache.update(last_url=href)
                        term_resp = requests.get(
                            href, headers=headers, timeout=_HTTP_TIMEOUT
                        )
                        if term_resp.status_code == 200:
                            tj = term_resp.json() or {}
                            sub2 = tj.get("submissionValue") or tj.get(
                                "cdisc_submission_value"
                            )
                            code2 = tj.get("code") or code
                            if code2 and sub2:
                                code_to_submission[str(code2)] = str(sub2).strip()
                    except REMOTE_PAYLOAD_ERRORS:
                        pass
        # Single endpoint only; no loop/break
    except REMOTE_PAYLOAD_ERRORS as e:
        _epoch_type_cache.update(last_error=str(e))
    _epoch_type_cache.update(last_status=last_status)
    _epoch_type_cache.update(_map=code_to_submission, _map_fetched_at=now)
    return code_to_submission


def get_epoch_parent_package_href_cached() -> str | None:
    """Return cached parentPackage href from the last Epoch Type API fetch.

    This depends on a prior call to load_epoch_type_options/map to populate the cache.
    """
    val = _epoch_type_cache.get("parent_package_href")
    return str(val) if val else None


def _next_uid_from_counter(
    cur: Any,
    soa_id: int,
    prefix: str,
    seed_fn: Callable[[], int],
    resync: bool = False,
) -> str:
    """Return the next `{prefix}{N}` UID for this SoA from the durable
    uid_counter table, never reusing a freed number. Lazily seeds the
    counter on first use from seed_fn() (a max-over-existing-rows
    scan), so a SoA that already has UIDs picks up where its current
    numbering left off. Assumes `cur` is a sqlite cursor within an
    open transaction.

    With `resync`, every call also runs seed_fn() and skips past any
    number already in use. Use it for prefixes whose rows other
    writers can create without this counter (legacy migrations,
    restored snapshots), so the counter can never fall behind and
    hand out a UID that already exists.
    """
    cur.execute(
        "SELECT 1 FROM uid_counter WHERE soa_id=? AND prefix=?",
        (soa_id, prefix),
    )
    seed = None
    if cur.fetchone() is None:
        seed = seed_fn()
        # Another connection may create the row first; either way the
        # UPDATE below then draws from it.
        cur.execute(
            "INSERT OR IGNORE INTO uid_counter (soa_id, prefix, next_n) VALUES (?,?,?)",
            (soa_id, prefix, seed + 1),
        )
    elif resync:
        seed = seed_fn()
    # Advance first, then read back. The UPDATE takes the write lock,
    # and the SELECT runs in the same transaction, so no other
    # connection can advance the counter in between and two
    # connections never take the same number. Reading first, as a
    # separate SELECT, could race: Python's sqlite3 runs a SELECT
    # before the first write in autocommit. (No UPDATE-returning clause:
    # it needs SQLite 3.35+, and the linked SQLite is not pinned.)
    cur.execute(
        "UPDATE uid_counter SET next_n = MAX(next_n, ?) + 1"
        " WHERE soa_id=? AND prefix=?",
        ((seed + 1) if seed is not None else 0, soa_id, prefix),
    )
    cur.execute(
        "SELECT next_n - 1 FROM uid_counter WHERE soa_id=? AND prefix=?",
        (soa_id, prefix),
    )
    (n,) = cur.fetchone()
    return f"{prefix}{n}"


def _max_numeric_suffix(rows, prefix: str) -> int:
    """Return the max `{prefix}{N}` suffix among uid rows (N digits only).

    Unlike `_max_suffix`, uids that do not match `{prefix}<digits>`
    (for example the legacy `Prefix_<soa>_<n>` form) are ignored
    rather than mis-parsed.
    """
    best = 0
    for row in rows:
        uid = row[0]
        if not uid or not uid.startswith(prefix):
            continue
        tail = uid[len(prefix) :]
        if tail.isdigit():
            best = max(best, int(tail))
    return best


def reserve_uid_floor(
    cur: Any,
    soa_id: int,
    prefix: str,
    uids,
    seed_fn: Callable[[], int],
) -> None:
    """Make sure the uid_counter for (soa_id, prefix) is past every uid
    in `uids`, so a UID that is freed or restored never gets reissued.

    Never lowers an existing counter. Seeds from `seed_fn()` first when
    the counter row does not exist yet, so call this *before* deleting
    rows that the seed depends on.
    """
    cur.execute(
        "SELECT next_n FROM uid_counter WHERE soa_id=? AND prefix=?",
        (soa_id, prefix),
    )
    row = cur.fetchone()
    base = row[0] if row is not None else seed_fn() + 1
    floor = _max_numeric_suffix([(u,) for u in uids], prefix) + 1
    target = max(base, floor)
    if row is None:
        cur.execute(
            "INSERT INTO uid_counter (soa_id, prefix, next_n) VALUES (?,?,?)",
            (soa_id, prefix, target),
        )
    elif target != row[0]:
        cur.execute(
            "UPDATE uid_counter SET next_n=? WHERE soa_id=? AND prefix=?",
            (target, soa_id, prefix),
        )


def _sync_global_uid_counter(cur: Any, prefix: str, seed: int) -> None:
    """Make sure global_uid_counter for prefix is past seed.

    Never lowers the counter. The INSERT takes the write lock, so the
    caller's next read of the counter sees every other connection's
    committed draws.
    """
    cur.execute(
        "INSERT OR IGNORE INTO global_uid_counter (prefix, next_n) VALUES (?,?)",
        (prefix, seed + 1),
    )
    cur.execute(
        "UPDATE global_uid_counter SET next_n = MAX(next_n, ?) WHERE prefix=?",
        (seed + 1, prefix),
    )


def _next_global_uid(cur: Any, prefix: str, seed: int) -> str:
    """Return the next `{prefix}{N}` from global_uid_counter, past seed.

    For uids numbered across the workbench rather than per study. Like
    _next_uid_from_counter, it advances and then reads back in one
    transaction, so two connections never take the same number.
    """
    _sync_global_uid_counter(cur, prefix, seed)
    cur.execute(
        "UPDATE global_uid_counter SET next_n = next_n + 1 WHERE prefix=?",
        (prefix,),
    )
    cur.execute("SELECT next_n - 1 FROM global_uid_counter WHERE prefix=?", (prefix,))
    (n,) = cur.fetchone()
    return f"{prefix}{n}"


CONCEPT_GROUP_UID_PREFIX = "ConceptGroup_"
# Every table that holds a concept group uid. Study rows point at a
# group by uid, so a number any of them uses is never issued.
CONCEPT_GROUP_UID_TABLES = (
    "concept_group",
    "activity_concept",
    "activity_surrogate",
    "biomedical_concept_surrogate",
    "activity_grouping_extension",
)


def _concept_group_uid_seed(cur: Any) -> int:
    best = 0
    for table in CONCEPT_GROUP_UID_TABLES:
        cur.execute(
            f"SELECT DISTINCT concept_group_uid FROM {table}"
            " WHERE concept_group_uid LIKE 'ConceptGroup_%'"
        )
        best = max(best, _max_numeric_suffix(cur.fetchall(), CONCEPT_GROUP_UID_PREFIX))
    return best


def get_next_concept_group_uid(cur: Any) -> str:
    """Next custom ConceptGroup_N, never reusing a number (issue #437).

    The counter is workbench-wide, since groups have no soa_id. Each
    call also skips past every number a group or a study row uses, so
    uids brought in by a bundle import, or left behind by a delete
    before this counter existed, are never issued again.
    """
    return _next_global_uid(cur, CONCEPT_GROUP_UID_PREFIX, _concept_group_uid_seed(cur))


def reserve_concept_group_uid(cur: Any, uid: str) -> None:
    """Keep uid from being issued again. Call before deleting a group."""
    floor = _max_numeric_suffix([(uid,)], CONCEPT_GROUP_UID_PREFIX)
    _sync_global_uid_counter(
        cur, CONCEPT_GROUP_UID_PREFIX, max(floor, _concept_group_uid_seed(cur))
    )


BC_SURROGATE_UID_PREFIX = "BiomedicalConceptSurrogate_"
# Tables whose surrogate_uid column holds a BC surrogate uid.
BC_SURROGATE_UID_TABLES = ("biomedical_concept_surrogate", "activity_surrogate")


def _bc_surrogate_uid_seed(cur: Any) -> int:
    """Highest surrogate number in use, in a table or the audit trail.

    The audit is scanned so a deleted surrogate's number, recorded
    only there, is never issued again.
    """
    best = 0
    for table in BC_SURROGATE_UID_TABLES:
        cur.execute(
            f"SELECT DISTINCT surrogate_uid FROM {table}"
            " WHERE surrogate_uid LIKE 'BiomedicalConceptSurrogate_%'"
        )
        best = max(best, _max_numeric_suffix(cur.fetchall(), BC_SURROGATE_UID_PREFIX))
    cur.execute(
        "SELECT before_json, after_json FROM biomedical_concept_surrogate_audit"
    )
    audited = []
    for raw_values in cur.fetchall():
        for raw in raw_values:
            if not raw:
                continue
            try:
                audited.append((json.loads(raw).get("surrogate_uid"),))
            except MALFORMED_JSON_ERRORS:
                continue
    return max(best, _max_numeric_suffix(audited, BC_SURROGATE_UID_PREFIX))


def get_next_bc_surrogate_uid(cur: Any) -> str:
    """Next BiomedicalConceptSurrogate_N, never reusing a number (#467).

    Surrogates are shared by every study, so the counter is
    workbench-wide, like get_next_concept_group_uid.
    """
    return _next_global_uid(cur, BC_SURROGATE_UID_PREFIX, _bc_surrogate_uid_seed(cur))


def reserve_bc_surrogate_uid(cur: Any, uid: str) -> None:
    """Keep uid from being issued again, e.g. one a bundle brought in."""
    floor = _max_numeric_suffix([(uid,)], BC_SURROGATE_UID_PREFIX)
    _sync_global_uid_counter(
        cur, BC_SURROGATE_UID_PREFIX, max(floor, _bc_surrogate_uid_seed(cur))
    )


ENCOUNTER_UID_PREFIX = "Encounter_"
INSTANCE_UID_PREFIX = "ScheduledActivityInstance_"


def _encounter_uid_seed(cur: Any, soa_id: int) -> int:
    cur.execute(
        "SELECT encounter_uid FROM visit WHERE soa_id=?"
        " AND encounter_uid LIKE 'Encounter_%'",
        (soa_id,),
    )
    return _max_numeric_suffix(cur.fetchall(), ENCOUNTER_UID_PREFIX)


def _instance_uid_seed(cur: Any, soa_id: int) -> int:
    cur.execute(
        "SELECT instance_uid FROM instances WHERE soa_id=?"
        " AND instance_uid LIKE 'ScheduledActivityInstance_%'",
        (soa_id,),
    )
    return _max_numeric_suffix(cur.fetchall(), INSTANCE_UID_PREFIX)


ELEMENT_UID_PREFIX = "StudyElement_"


def _element_uid_seed(cur: Any, soa_id: int) -> int:
    cur.execute(
        "SELECT element_id FROM element WHERE soa_id=?"
        " AND element_id LIKE 'StudyElement_%'",
        (soa_id,),
    )
    return _max_numeric_suffix(cur.fetchall(), ELEMENT_UID_PREFIX)


def get_next_element_uid(cur: Any, soa_id: int) -> str:
    """Next unique StudyElement_N, never reusing a freed N.

    Rollback re-points element children by this uid, so a deleted
    element's uid must never go to a new element.
    """
    return _next_uid_from_counter(
        cur,
        soa_id,
        ELEMENT_UID_PREFIX,
        lambda: _element_uid_seed(cur, soa_id),
        resync=True,
    )


def reserve_element_uid_floor(cur: Any, soa_id: int, uids) -> None:
    reserve_uid_floor(
        cur,
        soa_id,
        ELEMENT_UID_PREFIX,
        uids,
        lambda: _element_uid_seed(cur, soa_id),
    )


TIMELINE_UID_PREFIX = "ScheduleTimeline_"
DECISION_UID_PREFIX = "ScheduledDecisionInstance_"


def _timeline_uid_seed(cur: Any, soa_id: int) -> int:
    cur.execute(
        "SELECT schedule_timeline_uid FROM schedule_timelines"
        " WHERE soa_id=? AND schedule_timeline_uid LIKE 'ScheduleTimeline_%'",
        (soa_id,),
    )
    return _max_numeric_suffix(cur.fetchall(), TIMELINE_UID_PREFIX)


def _decision_uid_seed(cur: Any, soa_id: int) -> int:
    cur.execute(
        "SELECT instance_uid FROM decision_instances WHERE soa_id=?"
        " AND instance_uid LIKE 'ScheduledDecisionInstance_%'",
        (soa_id,),
    )
    return _max_numeric_suffix(cur.fetchall(), DECISION_UID_PREFIX)


def get_next_timeline_uid(cur: Any, soa_id: int) -> str:
    """Next unique ScheduleTimeline_N, never reusing a freed N."""
    return _next_uid_from_counter(
        cur,
        soa_id,
        TIMELINE_UID_PREFIX,
        lambda: _timeline_uid_seed(cur, soa_id),
    )


def get_next_decision_instance_uid(cur: Any, soa_id: int) -> str:
    """Next unique ScheduledDecisionInstance_N, never reusing a freed N."""
    return _next_uid_from_counter(
        cur,
        soa_id,
        DECISION_UID_PREFIX,
        lambda: _decision_uid_seed(cur, soa_id),
    )


def reserve_timeline_uid_floor(cur: Any, soa_id: int, uids) -> None:
    reserve_uid_floor(
        cur,
        soa_id,
        TIMELINE_UID_PREFIX,
        uids,
        lambda: _timeline_uid_seed(cur, soa_id),
    )


def reserve_decision_uid_floor(cur: Any, soa_id: int, uids) -> None:
    reserve_uid_floor(
        cur,
        soa_id,
        DECISION_UID_PREFIX,
        uids,
        lambda: _decision_uid_seed(cur, soa_id),
    )


def get_next_encounter_uid(cur: Any, soa_id: int) -> str:
    """Next unique Encounter_N for the SOA, never reusing a freed N."""
    return _next_uid_from_counter(
        cur,
        soa_id,
        ENCOUNTER_UID_PREFIX,
        lambda: _encounter_uid_seed(cur, soa_id),
    )


def get_next_instance_uid(cur: Any, soa_id: int) -> str:
    """Next unique ScheduledActivityInstance_N for the SOA, never
    reusing a freed N."""
    return _next_uid_from_counter(
        cur,
        soa_id,
        INSTANCE_UID_PREFIX,
        lambda: _instance_uid_seed(cur, soa_id),
    )


def reserve_encounter_uid_floor(cur: Any, soa_id: int, uids) -> None:
    reserve_uid_floor(
        cur,
        soa_id,
        ENCOUNTER_UID_PREFIX,
        uids,
        lambda: _encounter_uid_seed(cur, soa_id),
    )


def reserve_instance_uid_floor(cur: Any, soa_id: int, uids) -> None:
    reserve_uid_floor(
        cur,
        soa_id,
        INSTANCE_UID_PREFIX,
        uids,
        lambda: _instance_uid_seed(cur, soa_id),
    )


def _max_suffix(rows) -> int:
    """Return the max numeric `_N` suffix among a `fetchall()` of uid rows."""
    existing = [x[0] for x in rows if x[0]]
    if not existing:
        return 0
    try:
        return max(int(x.split("_")[1]) for x in existing)
    except (IndexError, TypeError, ValueError):
        return len(existing)


# Helper function to generate new quantity_uid value
def get_next_quantity_uid(cur: Any, soa_id: int) -> str:
    """Compute next unique Quantity_N for the given SOA."""

    def _seed() -> int:
        max_n = 0
        try:
            cur.execute(
                "SELECT mrd_quantity_uid FROM study_intervention"
                " WHERE soa_id=? AND mrd_quantity_uid LIKE 'Quantity_%'",
                (soa_id,),
            )
            for (uid,) in cur.fetchall():
                try:
                    n = int(uid.split("_")[-1])
                    if n > max_n:
                        max_n = n
                except (ValueError, IndexError):
                    pass
        except sqlite3.Error:
            pass
        try:
            cur.execute(
                "SELECT before_json, after_json FROM study_intervention_audit"
                " WHERE soa_id=?",
                (soa_id,),
            )
            for before_raw, after_raw in cur.fetchall():
                for raw in (before_raw, after_raw):
                    if not raw:
                        continue
                    try:
                        uid = json.loads(raw).get("mrd_quantity_uid", "")
                        if isinstance(uid, str) and uid.startswith("Quantity_"):
                            n = int(uid.split("_")[-1])
                            if n > max_n:
                                max_n = n
                    except MALFORMED_JSON_ERRORS:
                        pass
        except sqlite3.Error:
            pass
        return max_n

    return _next_uid_from_counter(cur, soa_id, "Quantity_", _seed)


def get_next_intercurrent_event_uid(cur: Any, soa_id: int) -> str:
    """Compute next unique IntercurrentEvent_N for the given SOA."""

    def _seed() -> int:
        max_n = 0
        try:
            cur.execute(
                "SELECT event_uid FROM intercurrent_event"
                " WHERE soa_id=? AND event_uid LIKE 'IntercurrentEvent_%'",
                (soa_id,),
            )
            for (uid,) in cur.fetchall():
                try:
                    n = int(uid.split("_")[-1])
                    if n > max_n:
                        max_n = n
                except (ValueError, IndexError):
                    pass
        except sqlite3.Error:
            pass
        try:
            cur.execute(
                "SELECT before_json, after_json FROM estimand_audit WHERE soa_id=?",
                (soa_id,),
            )
            for before_raw, after_raw in cur.fetchall():
                for raw in (before_raw, after_raw):
                    if not raw:
                        continue
                    try:
                        data = json.loads(raw)
                        ices = data.get("intercurrent_events") or []
                        for ice in ices:
                            uid = ice.get("event_uid", "")
                            if isinstance(uid, str) and uid.startswith(
                                "IntercurrentEvent_"
                            ):
                                n = int(uid.split("_")[-1])
                                if n > max_n:
                                    max_n = n
                    except MALFORMED_JSON_ERRORS:
                        pass
        except sqlite3.Error:
            pass
        return max_n

    return _next_uid_from_counter(cur, soa_id, "IntercurrentEvent_", _seed)


def get_next_indication_uid(cur: Any, soa_id: int) -> str:
    """Compute next unique Indication_N for the given SOA."""

    def _seed() -> int:
        max_n = 0
        try:
            cur.execute(
                "SELECT indication_uid FROM indication"
                " WHERE soa_id=? AND indication_uid LIKE 'Indication_%'",
                (soa_id,),
            )
            for (uid,) in cur.fetchall():
                try:
                    n = int(uid.split("_")[-1])
                    if n > max_n:
                        max_n = n
                except (ValueError, IndexError):
                    pass
        except sqlite3.Error:
            pass
        try:
            cur.execute(
                "SELECT before_json, after_json FROM indication_audit WHERE soa_id=?",
                (soa_id,),
            )
            for before_raw, after_raw in cur.fetchall():
                for raw in (before_raw, after_raw):
                    if not raw:
                        continue
                    try:
                        uid = json.loads(raw).get("indication_uid", "")
                        if isinstance(uid, str) and uid.startswith("Indication_"):
                            n = int(uid.split("_")[-1])
                            if n > max_n:
                                max_n = n
                    except MALFORMED_JSON_ERRORS:
                        pass
        except sqlite3.Error:
            pass
        return max_n

    return _next_uid_from_counter(cur, soa_id, "Indication_", _seed)


def get_next_study_identifier_uid(cur: Any, soa_id: int) -> str:
    """Compute next unique StudyIdentifier_N for the given SOA."""

    def _seed() -> int:
        max_n = 0
        try:
            cur.execute(
                "SELECT study_identifier_uid FROM study_identifier"
                " WHERE soa_id=? AND study_identifier_uid"
                " LIKE 'StudyIdentifier_%'",
                (soa_id,),
            )
            for (uid,) in cur.fetchall():
                try:
                    n = int(uid.split("_")[-1])
                    if n > max_n:
                        max_n = n
                except (ValueError, IndexError):
                    pass
        except sqlite3.Error:
            pass
        try:
            cur.execute(
                "SELECT before_json, after_json FROM study_identifier_audit"
                " WHERE soa_id=?",
                (soa_id,),
            )
            for before_raw, after_raw in cur.fetchall():
                for raw in (before_raw, after_raw):
                    if not raw:
                        continue
                    try:
                        uid = json.loads(raw).get("study_identifier_uid", "")
                        if isinstance(uid, str) and uid.startswith("StudyIdentifier_"):
                            n = int(uid.split("_")[-1])
                            if n > max_n:
                                max_n = n
                    except MALFORMED_JSON_ERRORS:
                        pass
        except sqlite3.Error:
            pass
        return max_n

    return _next_uid_from_counter(cur, soa_id, "StudyIdentifier_", _seed)


def _max_embedded_copy_suffix(cur: Any, soa_id: int, prefix: str) -> int:
    """Max `{prefix}N` among the embedded copy uids of a SoA, so the
    allocators that own a prefix never hand out a copy's uid."""
    cur.execute(
        "SELECT copy_uid FROM embedded_copy_uid WHERE soa_id=? AND copy_uid LIKE ?",
        (soa_id, f"{prefix}%"),
    )
    return _max_numeric_suffix(cur.fetchall(), prefix)


def _max_uid_in_audit(cur: Any, soa_id: int, table: str, col: str, prefix: str) -> int:
    """Max `{prefix}N` recorded in an audit table's before/after JSON,
    so a deleted row's uid is never reissued."""
    best = 0
    cur.execute(
        f"SELECT before_json, after_json FROM {table} WHERE soa_id=?", (soa_id,)
    )
    for row in cur.fetchall():
        for raw in row:
            if not raw:
                continue
            try:
                uid = json.loads(raw).get(col)
            except MALFORMED_JSON_ERRORS:
                continue
            best = max(best, _max_numeric_suffix([(uid,)], prefix))
    return best


def get_next_transition_rule_uid(cur: Any, soa_id: int) -> str:
    """Compute next unique TransitionRule_N for the given SOA."""
    prefix = "TransitionRule_"

    def _seed() -> int:
        cur.execute(
            "SELECT transition_rule_uid FROM transition_rule WHERE soa_id=?",
            (soa_id,),
        )
        return max(
            _max_numeric_suffix(cur.fetchall(), prefix),
            _max_uid_in_audit(
                cur, soa_id, "transition_rule_audit", "transition_rule_uid", prefix
            ),
            _max_embedded_copy_suffix(cur, soa_id, prefix),
        )

    return _next_uid_from_counter(cur, soa_id, prefix, _seed, resync=True)


def get_next_geographic_scope_uid(cur: Any, soa_id: int) -> str:
    """Compute next unique GeographicScope_N for the given SOA."""
    prefix = "GeographicScope_"

    def _seed() -> int:
        cur.execute(
            "SELECT scope_uid FROM amendment_geographic_scope WHERE soa_id=?",
            (soa_id,),
        )
        return max(
            _max_numeric_suffix(cur.fetchall(), prefix),
            _max_uid_in_audit(
                cur, soa_id, "amendment_geographic_scope_audit", "scope_uid", prefix
            ),
            _max_embedded_copy_suffix(cur, soa_id, prefix),
        )

    return _next_uid_from_counter(cur, soa_id, prefix, _seed, resync=True)


# Helper function to generate new alias_code_uid value
def get_next_alias_code_uid(cur: Any, soa_id: int) -> str:
    """Compute next unique AliasCode_N for the given SOA."""

    def _seed() -> int:
        cur.execute(
            "SELECT alias_code_uid from alias_code"
            " WHERE soa_id=? AND alias_code_uid LIKE 'AliasCode_%'",
            (soa_id,),
        )
        return max(
            _max_suffix(cur.fetchall()),
            _max_embedded_copy_suffix(cur, soa_id, "AliasCode_"),
        )

    return _next_uid_from_counter(cur, soa_id, "AliasCode_", _seed, resync=True)


# Helper function to generate new code_uid value
def get_next_code_uid(cur: Any, soa_id: int) -> str:
    """Compute next unique Code_N for the given SOA."""

    def _seed() -> int:
        cur.execute(
            "SELECT code_uid FROM code_association WHERE soa_id=? AND code_uid LIKE 'Code_%'"
            " UNION"
            " SELECT code_uid FROM code WHERE soa_id=? AND code_uid LIKE 'Code_%'",
            (soa_id, soa_id),
        )
        return max(
            _max_suffix(cur.fetchall()),
            _max_embedded_copy_suffix(cur, soa_id, "Code_"),
        )

    return _next_uid_from_counter(cur, soa_id, "Code_", _seed, resync=True)


def get_next_biomedical_concept_property_uid(cur: Any, soa_id: int) -> str:
    """Compute next unique BiomedicalConceptProperty_N for the given SOA."""

    def _seed() -> int:
        cur.execute(
            "SELECT biomedical_concept_property_uid FROM"
            " biomedical_concept_property WHERE soa_id=?"
            " AND biomedical_concept_property_uid LIKE"
            " 'BiomedicalConceptProperty_%'",
            (soa_id,),
        )
        return _max_suffix(cur.fetchall())

    return _next_uid_from_counter(cur, soa_id, "BiomedicalConceptProperty_", _seed)


def get_next_response_code_uid(cur: Any, soa_id: int) -> str:
    """Compute next unique ResponseCode_N for the given SOA."""

    def _seed() -> int:
        cur.execute(
            "SELECT response_code_uid FROM bcp_response_code"
            " WHERE soa_id=?"
            " AND response_code_uid LIKE 'ResponseCode_%'",
            (soa_id,),
        )
        return _max_suffix(cur.fetchall())

    return _next_uid_from_counter(cur, soa_id, "ResponseCode_", _seed)


def get_next_extension_attribute_uid(cur: Any, soa_id: int) -> str:
    """Compute next unique ExtensionAttribute_N for the given SOA.

    Scans activity_concept_dss, activity_concept_crf,
    soa_tool_extension, and activity_grouping_extension. Resyncs on
    every call: rollback and legacy data write these uids without the
    counter, and USDM requires every id in a document to be unique.
    Call once per uid; never derive further uids by adding to N.
    """

    def _seed() -> int:
        cur.execute(
            "SELECT extension_attribute_uid FROM activity_concept_dss"
            " WHERE soa_id=?"
            " AND extension_attribute_uid LIKE 'ExtensionAttribute_%'"
            " UNION ALL"
            " SELECT extension_attribute_uid FROM activity_concept_crf"
            " WHERE soa_id=?"
            " AND extension_attribute_uid LIKE 'ExtensionAttribute_%'"
            " UNION ALL"
            " SELECT ea_outer_uid FROM soa_tool_extension WHERE soa_id=?"
            " UNION ALL"
            " SELECT ea_name_uid FROM soa_tool_extension WHERE soa_id=?"
            " UNION ALL"
            " SELECT ea_version_uid FROM soa_tool_extension WHERE soa_id=?"
            " UNION ALL"
            " SELECT ea_date_uid FROM soa_tool_extension WHERE soa_id=?"
            " UNION ALL"
            " SELECT ea_outer_uid FROM activity_grouping_extension"
            " WHERE soa_id=?"
            " UNION ALL"
            " SELECT ea_scheme_uid FROM activity_grouping_extension"
            " WHERE soa_id=?"
            " UNION ALL"
            " SELECT ea_value_uid FROM activity_grouping_extension"
            " WHERE soa_id=?",
            (soa_id,) * 9,
        )
        return _max_suffix(cur.fetchall())

    return _next_uid_from_counter(
        cur, soa_id, "ExtensionAttribute_", _seed, resync=True
    )


# Every column holding an ExtensionAttribute_N uid, in keep-first
# order for dedupe_extension_attribute_uids. DSS and CRF rows come
# first because freeze diffs compare their uids; the tool and
# BC-grouping extensions are regenerated metadata.
EXTENSION_ATTRIBUTE_UID_HOLDERS = (
    ("activity_concept_dss", "extension_attribute_uid"),
    ("activity_concept_crf", "extension_attribute_uid"),
    ("activity_grouping_extension", "ea_outer_uid"),
    ("activity_grouping_extension", "ea_scheme_uid"),
    ("activity_grouping_extension", "ea_value_uid"),
    ("soa_tool_extension", "ea_outer_uid"),
    ("soa_tool_extension", "ea_name_uid"),
    ("soa_tool_extension", "ea_version_uid"),
    ("soa_tool_extension", "ea_date_uid"),
)


def dedupe_extension_attribute_uids(cur: Any, soa_id: Optional[int] = None) -> int:
    """Give every ExtensionAttribute_N uid a single holder.

    When a uid is held more than once within a SoA, the first holder
    in EXTENSION_ATTRIBUTE_UID_HOLDERS order (lowest row id within a
    column) keeps it and every other holder gets a fresh uid from the
    counter. Scoped to soa_id when given, else every SoA. Returns the
    number of uids reassigned.
    """
    where = " AND soa_id=?" if soa_id is not None else ""
    args = (soa_id,) if soa_id is not None else ()
    holders: Dict[tuple, list] = {}
    for table, col in EXTENSION_ATTRIBUTE_UID_HOLDERS:
        cur.execute(
            f"SELECT soa_id, {col}, id FROM {table}"
            f" WHERE {col} IS NOT NULL AND {col} != ''{where} ORDER BY id",
            args,
        )
        for row_soa, uid, row_id in cur.fetchall():
            holders.setdefault((row_soa, uid), []).append((table, col, row_id))
    reassigned = 0
    for (row_soa, _uid), held_by in holders.items():
        for table, col, row_id in held_by[1:]:
            cur.execute(
                f"UPDATE {table} SET {col}=? WHERE id=?",
                (get_next_extension_attribute_uid(cur, row_soa), row_id),
            )
            reassigned += 1
    return reassigned


def get_next_extension_class_uid(cur: Any, soa_id: int) -> str:
    """Compute next unique ExtensionClass_N for the given SOA.

    Scans soa_tool_extension.ec_uid and
    activity_grouping_extension.ec_uid to seed the counter.
    """

    def _seed() -> int:
        cur.execute(
            "SELECT ec_uid FROM soa_tool_extension"
            " WHERE soa_id=?"
            " AND ec_uid LIKE 'ExtensionClass_%'"
            " UNION ALL"
            " SELECT ec_uid FROM activity_grouping_extension"
            " WHERE soa_id=?"
            " AND ec_uid LIKE 'ExtensionClass_%'",
            (soa_id, soa_id),
        )
        return _max_suffix(cur.fetchall())

    return _next_uid_from_counter(cur, soa_id, "ExtensionClass_", _seed, resync=True)


def get_next_concept_uid(cur: Any, soa_id: int) -> str:
    """Compute next unique BiomedicalConcept_N for the given SOA.

    Seeds from the biomedical_concept table AND its audit trail, so a
    UID retired via _cleanup_orphaned_concept_rows is never reissued.
    """

    def _seed() -> int:
        max_n = 0
        try:
            cur.execute(
                "SELECT biomedical_concept_uid FROM biomedical_concept"
                " WHERE soa_id=?"
                " AND biomedical_concept_uid LIKE 'BiomedicalConcept_%'",
                (soa_id,),
            )
            max_n = _max_suffix(cur.fetchall())
        except sqlite3.Error:
            pass
        try:
            cur.execute(
                "SELECT before_json, after_json FROM biomedical_concept_audit"
                " WHERE soa_id=?",
                (soa_id,),
            )
            for before_raw, after_raw in cur.fetchall():
                for raw in (before_raw, after_raw):
                    if not raw:
                        continue
                    try:
                        uid = json.loads(raw).get("biomedical_concept_uid", "")
                        if isinstance(uid, str) and uid.startswith(
                            "BiomedicalConcept_"
                        ):
                            n = int(uid.split("_")[-1])
                            if n > max_n:
                                max_n = n
                    except MALFORMED_JSON_ERRORS:
                        pass
        except sqlite3.Error:
            pass
        return max_n

    return _next_uid_from_counter(cur, soa_id, "BiomedicalConcept_", _seed)


def resolve_instance_id_for_visit(cur, soa_id: int, visit_id: int) -> Optional[int]:
    """Return the single instance id behind a visit, else None.

    A visit maps to instances through its encounter_uid. The result is
    None when the visit has no encounter or when zero or several
    instances share it (ambiguous), so callers never guess.
    """
    cur.execute(
        "SELECT i.id FROM visit v "
        "INNER JOIN instances i "
        "ON i.encounter_uid = v.encounter_uid AND i.soa_id = v.soa_id "
        "WHERE v.soa_id=? AND v.id=? AND v.encounter_uid IS NOT NULL",
        (soa_id, visit_id),
    )
    rows = cur.fetchall()
    return rows[0][0] if len(rows) == 1 else None


def find_visit_cell(cur, soa_id: int, visit_id: int, activity_id: int):
    """Find the matrix cell a visit-keyed write should act on.

    Looks for a cell keyed on visit_id first, then for an instance-keyed
    cell on the single instance the visit resolves to, so visit- and
    instance-keyed writes converge on one row per instance and
    activity. Returns ``(row, instance_id)`` where row is
    ``(id, instance_id)`` or None, and instance_id is the resolved
    instance (None when the visit does not map to exactly one).
    """
    cur.execute(
        "SELECT id, instance_id FROM matrix_cells "
        "WHERE soa_id=? AND visit_id=? AND activity_id=?",
        (soa_id, visit_id, activity_id),
    )
    row = cur.fetchone()
    if row:
        return row, row[1]
    inst_id = resolve_instance_id_for_visit(cur, soa_id, visit_id)
    if inst_id is None:
        return None, None
    cur.execute(
        "SELECT id, instance_id FROM matrix_cells "
        "WHERE soa_id=? AND instance_id=? AND activity_id=?",
        (soa_id, inst_id, activity_id),
    )
    return cur.fetchone(), inst_id


def soa_exists(soa_id: int) -> bool:
    """Return True if an SOA row exists with the given id."""
    try:
        conn = _connect()
        cur = conn.cursor()
        cur.execute("SELECT 1 FROM soa WHERE id=?", (soa_id,))
        ok = cur.fetchone() is not None
        conn.close()
        return ok
    except sqlite3.Error:
        return False


def table_has_columns(cur: Any, table: str, required: List[str] | tuple) -> bool:
    """Return True if all required column names exist in the given table.

    Parameters:
      cur: sqlite3 cursor
      table: table name (constant in code; not user-provided)
      required: iterable of column names to check
    """
    try:
        cur.execute(f"PRAGMA table_info({table})")
        cols = {r[1] for r in cur.fetchall()}
        return all(c in cols for c in required)
    except sqlite3.Error:
        return False


def get_study_timing_type(codelist_code: str) -> Dict[str, str]:
    """Return {submissionValue: code} from CDISC Library DDF CT."""
    return get_ddf_ct_codelist_map_by_submission(codelist_code)


def _name_uid_options(rows: Iterable[tuple]) -> Dict[str, str]:
    """Return {label: uid} for an edit-page dropdown, one entry per uid.

    The label is the name. A name used by more than one row, or a
    missing name, gets the uid appended so no row is dropped: a row
    whose uid had no option would render with nothing selected, and
    saving the row would post the select empty and clear the link.
    """
    rows = [(name, str(uid)) for name, uid in rows if uid]
    counts: Dict[str, int] = {}
    for name, _uid in rows:
        if name is not None:
            counts[str(name)] = counts.get(str(name), 0) + 1
    options: Dict[str, str] = {}
    for name, uid in rows:
        if name is None or str(name) == "":
            label = uid
        elif counts[str(name)] > 1:
            label = f"{name} ({uid})"
        else:
            label = str(name)
        options[label] = uid
    return options


def get_conditions(soa_id: int) -> Dict[str, str]:
    """
    Return a dictionary of {name: condition_assignment_uid} from condition_assignment table

    :param soa_id: soa identifier
    :type soa_id: int
    :return {name: condition_assignment_uid}
    :rtype: Dict[str, str]
    """
    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        "SELECT name,condition_assignment_uid FROM condition_assignment WHERE soa_id=? ORDER BY name",
        (soa_id,),
    )
    rows = cur.fetchall()
    conn.close()
    return _name_uid_options(rows)


def get_scheduled_activity_instance(soa_id: int) -> Dict[str, str]:
    """
    Return Dictionary of {name: instance_uid} from instances table

    :param soa_id: soa identifier
    :type soa_id: int
    :return: {name: instance_uid}
    :rtype: Dict[str, str]
    """
    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        """
        SELECT name,instance_uid FROM instances WHERE soa_id=?
        UNION
        SELECT name,instance_uid FROM decision_instances WHERE soa_id=?
        ORDER BY name
        """,
        (soa_id, soa_id),
    )
    rows = cur.fetchall()
    conn.close()
    return _name_uid_options(rows)


def get_schedule_timeline(soa_id: int) -> Dict[str, str]:
    """
    Return list of {name: schedule_timeline_uid} from schedule_timelines

    :param soa_id: soa identifier
    :type soa_id: int
    :return: {name: schedule_timeline_uid}
    :rtype: Dict[str, str]
    """
    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        "SELECT name,schedule_timeline_uid FROM schedule_timelines WHERE soa_id=? ORDER BY schedule_timeline_uid",
        (soa_id,),
    )
    rows = cur.fetchall()
    conn.close()
    return _name_uid_options(rows)


def get_encounter_id(soa_id: int) -> Dict[str, str]:
    """Return a dictionary of {name: encounter_uid} from the visit table"""
    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        "SELECT name,encounter_uid FROM visit WHERE soa_id=? ORDER BY encounter_uid",
        (soa_id,),
    )
    rows = cur.fetchall()
    conn.close()
    return _name_uid_options(rows)


def get_epoch_uid(soa_id: int) -> Dict[str, str]:
    """Return a dictionary of {name: epoch_uid} from the epoch table"""
    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        "SELECT name, epoch_uid FROM epoch WHERE soa_id=? ORDER BY epoch_uid",
        (soa_id,),
    )
    rows = cur.fetchall()
    conn.close()
    return _name_uid_options(rows)


def get_epoch_id(soa_id: int) -> Dict[str, str]:
    """Return dictionary of {id: name} from epoch table"""
    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        "SELECT id,name FROM epoch WHERE soa_id=? ORDER BY id,name",
        (soa_id,),
    )
    rows = cur.fetchall()
    conn.close()
    return {int(id): str(name) for (id, name) in rows if id is not None}


def get_sdtm_submission_values(url: str, codelist_code: str) -> Dict[str, str]:
    """Return a mapping of {conceptId: submissionValue} from the CDISC Library
    for the given codelist_code. `url` should be the codelists base endpoint.
    """
    full_url = f"{url.rstrip('/')}/{codelist_code}"
    headers: dict[str, str] = {"Accept": "application/json"}
    subscription_key = os.environ.get("CDISC_SUBSCRIPTION_KEY")
    api_key = os.environ.get("CDISC_API_KEY") or os.environ.get(
        "CDISC_SUBSCRIPTION_KEY"
    )
    unified_key = subscription_key or api_key
    if unified_key:
        headers["Ocp-Apim-Subscription-Key"] = unified_key
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
        headers["api-key"] = api_key

    mapping: Dict[str, str] = {}
    try:
        resp = requests.get(full_url, headers=headers, timeout=_HTTP_TIMEOUT)
        if resp.status_code != 200:
            return {}
        data = resp.json() or {}

        # Prefer top-level 'terms'; fall back to HAL-style links
        terms: List[dict] = []
        if isinstance(data, dict) and isinstance(data.get("terms"), list):
            terms = data.get("terms") or []
        elif isinstance(data, list):
            terms = data
        else:
            terms = data.get("_links", {}).get("terms", []) or []

        for t in terms:
            if not isinstance(t, dict):
                continue
            code = t.get("conceptId") or t.get("code") or t.get("termCode")
            sv = t.get("submissionValue") or t.get("cdisc_submission_value")
            if code and sv:
                mapping[str(code)] = str(sv).strip()
                continue

            # If only a link is provided, follow it to resolve fields
            href = t.get("href") or t.get("_href")
            if not href:
                linkself = t.get("_links", {}).get("self", {})
                href = linkself.get("href") if isinstance(linkself, dict) else None
            if href:
                try:
                    tr = requests.get(href, headers=headers, timeout=_HTTP_TIMEOUT)
                    if tr.status_code == 200:
                        tj = tr.json() or {}
                        code2 = tj.get("conceptId") or tj.get("code") or code
                        sv2 = tj.get("submissionValue") or tj.get(
                            "cdisc_submission_value"
                        )
                        if code2 and sv2:
                            mapping[str(code2)] = str(sv2).strip()
                except REMOTE_PAYLOAD_ERRORS:
                    pass

        return mapping
    except REMOTE_PAYLOAD_ERRORS:
        return {}


def get_study_timings(soa_id: int) -> Dict[str, str]:
    """Return a Dict of {name: timing_uid} from the database
    `timing` table for the SOA

    """
    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        "SELECT name,timing_uid from timing WHERE soa_id=? ORDER BY name",
        (soa_id,),
    )
    rows = cur.fetchall()
    conn.close()
    return {
        str(name): str(timing_uid) for (name, timing_uid) in rows if name is not None
    }


def get_study_transition_rules(soa_id: int) -> Dict[str, str]:
    """Return a Dict of {name: transition_rule_uid} from the database
    `transition_rule` table for the SOA

    """
    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        "SELECT name,transition_rule_uid from transition_rule WHERE soa_id=? ORDER BY name",
        (soa_id,),
    )
    rows = cur.fetchall()
    conn.close()
    return {
        str(name): str(transition_rule_uid)
        for (name, transition_rule_uid) in rows
        if name is not None
    }


def get_timing_id(soa_id: int) -> Dict[str, str]:
    """Return a dictionary of {id: name} from timing table"""
    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        "SELECT id,name from timing WHERE soa_id=? ORDER BY id,name",
        (soa_id,),
    )
    rows = cur.fetchall()
    conn.close()
    return {int(id): str(name) for (id, name) in rows if id is not None}


def get_encounter_type_sv(soa_id: int, code_uid: str):
    """Return (submission_value,) for the encounter type using Code_{n} value.

    Looks up the code/codelist_code from code_association, then resolves the
    submission value via the cached DDF CT package. Returns None when not found,
    matching the previous DB-JOIN behavior.
    """
    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        "SELECT c.codelist_code, c.code "
        "FROM visit v "
        "INNER JOIN code_association c ON v.type=c.code_uid AND v.soa_id=c.soa_id "
        "WHERE v.soa_id=? AND v.type=?",
        (soa_id, code_uid),
    )
    row = cur.fetchone()
    conn.close()
    if not row:
        return None
    codelist_code, code = row
    term = get_ddf_ct_term(codelist_code, code)
    if not term:
        return None
    return (term.get("submission_value") or "",)


def get_latest_sdtm_ct_href(timeout: int = 10) -> str | None:
    """Return the href for the latest SDTM Controlled Terminology package."""
    url = "https://library.cdisc.org/api/mdr/ct/packages"
    headers: dict[str, str] = {"Accept": "application/json"}
    subscription_key = os.environ.get("CDISC_SUBSCRIPTION_KEY")
    api_key = os.environ.get("CDISC_API_KEY") or subscription_key
    if subscription_key:
        headers["Ocp-Apim-Subscription-Key"] = subscription_key
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
        headers["api-key"] = api_key

    def _extract_date(name: str) -> tuple:
        parts = name.split("-")
        if len(parts) >= 4 and parts[0].lower() == "sdtmct":
            try:
                return int(parts[1]), int(parts[2]), int(parts[3])
            except ValueError:
                pass
        return (0, 0, 0)

    try:
        resp = requests.get(url, headers=headers, timeout=timeout)
        if resp.status_code != 200:
            return None
        payload = resp.json() or {}
    except REMOTE_PAYLOAD_ERRORS:
        return None

    packages = []
    if isinstance(payload, list):
        packages = payload
    elif isinstance(payload, dict):
        packages = (
            payload.get("packages")
            or payload.get("_embedded", {}).get("packages")
            or payload.get("items")
            or payload.get("_links", {}).get("packages")
            or []
        )

    latest = None
    latest_date = (0, 0, 0)
    for pkg in packages:
        if not isinstance(pkg, dict):
            continue
        raw_href = (
            pkg.get("href")
            or pkg.get("url")
            or pkg.get("_links", {}).get("self", {}).get("href")
        )
        title = pkg.get("name") or pkg.get("packageName") or pkg.get("title") or ""
        segment = (raw_href or "").rstrip("/").split("/")[-1]
        name = (segment or title).lower()
        if not name.startswith("sdtmct-"):
            continue
        date_tuple = _extract_date(name)
        if date_tuple <= latest_date:
            continue
        latest = name
        latest_date = date_tuple

    return latest


def _ct_auth_headers() -> dict[str, str]:
    headers: dict[str, str] = {"Accept": "application/json"}
    subscription_key = os.environ.get("CDISC_SUBSCRIPTION_KEY")
    api_key = os.environ.get("CDISC_API_KEY") or subscription_key
    if subscription_key:
        headers["Ocp-Apim-Subscription-Key"] = subscription_key
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
        headers["api-key"] = api_key
    return headers


def _flatten_ct_package(payload: Any) -> tuple[list[dict], int]:
    """Flatten a CDISC CT package payload into a list of term rows.

    Returns (rows, codelist_count). Parses defensively so HAL-style
    _embedded / _links variants and plain `codelists` all work.
    """
    codelists: list[Any] = []
    if isinstance(payload, dict):
        if isinstance(payload.get("codelists"), list):
            codelists = payload["codelists"]
        elif isinstance(payload.get("_embedded"), dict) and isinstance(
            payload["_embedded"].get("codelists"), list
        ):
            codelists = payload["_embedded"]["codelists"]
        elif isinstance(payload.get("_links"), dict) and isinstance(
            payload["_links"].get("codelists"), list
        ):
            codelists = payload["_links"]["codelists"]

    rows: list[dict] = []
    for cl in codelists:
        if not isinstance(cl, dict):
            continue
        cl_code = cl.get("conceptId") or cl.get("code") or ""
        cl_name = cl.get("submissionValue") or cl.get("name") or ""
        terms = cl.get("terms")
        if not isinstance(terms, list):
            embedded = cl.get("_embedded")
            if isinstance(embedded, dict):
                terms = embedded.get("terms") or []
            else:
                terms = []
        for term in terms:
            if not isinstance(term, dict):
                continue
            syns = term.get("synonyms")
            if isinstance(syns, list):
                synonyms = "; ".join(str(s) for s in syns if s)
            else:
                synonyms = ""
            rows.append(
                {
                    "code": term.get("conceptId") or term.get("code") or "",
                    "codelist_code": cl_code,
                    "codelist_name": cl_name,
                    "submission_value": term.get("submissionValue") or "",
                    "definition": term.get("definition") or "",
                    "synonyms": synonyms,
                    "preferred_term": term.get("preferredTerm") or "",
                }
            )
    return rows, len(codelists)


def _get_latest_ct_package_slug(prefix: str, timeout: int = 10) -> str | None:
    """Return the latest CT package slug matching `<prefix>-YYYY-MM-DD`.

    `prefix` is the lower-case package family, e.g. "sdtmct" or "cdashct".
    """
    url = "https://library.cdisc.org/api/mdr/ct/packages"
    headers = _ct_auth_headers()
    lead = f"{prefix.lower()}-"

    def _extract_date(name: str) -> tuple:
        if not name.lower().startswith(lead):
            return (0, 0, 0)
        rest = name[len(lead) :]
        parts = rest.split("-")
        if len(parts) >= 3:
            try:
                return int(parts[0]), int(parts[1]), int(parts[2])
            except ValueError:
                pass
        return (0, 0, 0)

    try:
        resp = requests.get(url, headers=headers, timeout=timeout)
        if resp.status_code != 200:
            return None
        payload = resp.json() or {}
    except REMOTE_PAYLOAD_ERRORS:
        return None

    packages: list = []
    if isinstance(payload, list):
        packages = payload
    elif isinstance(payload, dict):
        packages = (
            payload.get("packages")
            or payload.get("_embedded", {}).get("packages")
            or payload.get("items")
            or payload.get("_links", {}).get("packages")
            or []
        )

    latest = None
    latest_date = (0, 0, 0)
    for pkg in packages:
        if not isinstance(pkg, dict):
            continue
        raw_href = (
            pkg.get("href")
            or pkg.get("url")
            or pkg.get("_links", {}).get("self", {}).get("href")
        )
        title = pkg.get("name") or pkg.get("packageName") or pkg.get("title") or ""
        segment = (raw_href or "").rstrip("/").split("/")[-1]
        name = (segment or title).lower()
        if not name.startswith(lead):
            continue
        date_tuple = _extract_date(name)
        if date_tuple <= latest_date:
            continue
        latest = name
        latest_date = date_tuple

    return latest


def get_latest_cdash_ct_href(timeout: int = 10) -> str | None:
    """Return the href (slug) for the latest CDASH CT package."""
    return _get_latest_ct_package_slug("cdashct", timeout=timeout)


def get_latest_define_xml_ct_href(timeout: int = 10) -> str | None:
    """Return the href (slug) for the latest Define-XML CT package."""
    return _get_latest_ct_package_slug("define-xmlct", timeout=timeout)


def get_latest_protocol_ct_href(timeout: int = 10) -> str | None:
    """Return the href (slug) for the latest Protocol CT package."""
    return _get_latest_ct_package_slug("protocolct", timeout=timeout)


def get_latest_ddf_ct_href(timeout: int = 10) -> str | None:
    """Return the href (slug) for the latest DDF CT package."""
    return _get_latest_ct_package_slug("ddfct", timeout=timeout)


def _get_ct_rows(
    cache: CachedResource,
    ttl: int,
    label: str,
    get_slug_fn,
    force: bool,
    timeout: int,
) -> dict:
    """Fetch, flatten, and cache a CDISC CT package payload.

    Returns { slug, rows, codelist_count, error, fetched_at } and never raises.
    """
    now = time.time()
    if not force and cache.is_fresh("rows", now, allow_empty=True, ttl=ttl):
        return {
            "slug": cache["slug"],
            "rows": cache["rows"],
            "codelist_count": cache["codelist_count"],
            "error": cache["last_error"],
            "fetched_at": cache["fetched_at"],
        }

    def _fail(err: str, slug: str | None, status: int | None) -> dict:
        cache.fail(err, now, slug=slug, rows=[], codelist_count=0, last_status=status)
        return {
            "slug": slug,
            "rows": [],
            "codelist_count": 0,
            "error": err,
            "fetched_at": now,
        }

    slug = get_slug_fn(timeout=timeout)
    if not slug:
        return _fail(
            f"Could not discover latest {label} package from CDISC Library.",
            None,
            None,
        )

    url = f"https://library.cdisc.org/api/mdr/ct/packages/{slug}"
    headers = _ct_auth_headers()
    try:
        resp = requests.get(url, headers=headers, timeout=timeout)
    except Exception:
        logger.exception("%s request failed", label)
        return _fail(f"{label} request failed.", slug, None)

    if resp.status_code != 200:
        return _fail(
            f"{label} API returned HTTP {resp.status_code}", slug, resp.status_code
        )

    try:
        payload = resp.json() or {}
    except Exception:
        logger.exception("%s response not JSON.", label)
        return _fail(f"{label} response not JSON.", slug, resp.status_code)

    rows, codelist_count = _flatten_ct_package(payload)
    cache.store(
        now,
        slug=slug,
        rows=rows,
        codelist_count=codelist_count,
        last_status=resp.status_code,
    )
    return {
        "slug": slug,
        "rows": rows,
        "codelist_count": codelist_count,
        "error": None,
        "fetched_at": now,
    }


def get_sdtm_ct_rows(force: bool = False, timeout: int = 30) -> dict:
    """Fetch and cache the latest SDTM CT package, flattened to term rows."""
    return _get_ct_rows(
        _sdtm_ct_cache,
        _SDTM_CT_CACHE_TTL,
        "SDTM CT",
        get_latest_sdtm_ct_href,
        force,
        timeout,
    )


def get_cdash_ct_rows(force: bool = False, timeout: int = 30) -> dict:
    """Fetch and cache the latest CDASH CT package, flattened to term rows."""
    return _get_ct_rows(
        _cdash_ct_cache,
        _CDASH_CT_CACHE_TTL,
        "CDASH CT",
        get_latest_cdash_ct_href,
        force,
        timeout,
    )


def get_define_xml_ct_rows(force: bool = False, timeout: int = 30) -> dict:
    """Fetch and cache the latest Define-XML CT package, flattened to term rows."""
    return _get_ct_rows(
        _define_xml_ct_cache,
        _DEFINE_XML_CT_CACHE_TTL,
        "Define-XML CT",
        get_latest_define_xml_ct_href,
        force,
        timeout,
    )


def get_protocol_ct_rows(force: bool = False, timeout: int = 30) -> dict:
    """Fetch and cache the latest Protocol CT package, flattened to term rows."""
    return _get_ct_rows(
        _protocol_ct_cache,
        _PROTOCOL_CT_CACHE_TTL,
        "Protocol CT",
        get_latest_protocol_ct_href,
        force,
        timeout,
    )


def get_protocol_ct_codelist_map(codelist_code: str) -> Dict[str, str]:
    """Return {code: submission_value} for the given Protocol CT codelist.

    Uses the cached Protocol CT package. Empty dict on fetch failure.
    """
    payload = get_protocol_ct_rows()
    rows = payload.get("rows") or []
    return {
        str(r.get("code") or ""): str(r.get("submission_value") or "")
        for r in rows
        if r.get("codelist_code") == codelist_code and r.get("code")
    }


def get_protocol_ct_term(codelist_code: str, code: str) -> Optional[dict]:
    """Return the term row for the given codelist_code + term code, or None."""
    if not code:
        return None
    payload = get_protocol_ct_rows()
    rows = payload.get("rows") or []
    for r in rows:
        if r.get("codelist_code") == codelist_code and r.get("code") == code:
            return r
    return None


def get_ddf_ct_rows(force: bool = False, timeout: int = 30) -> dict:
    """Fetch and cache the latest DDF CT package, flattened to term rows."""
    return _get_ct_rows(
        _ddf_ct_cache,
        _DDF_CT_CACHE_TTL,
        "DDF CT",
        get_latest_ddf_ct_href,
        force,
        timeout,
    )


def get_ddf_ct_codelist_map(codelist_code: str) -> Dict[str, str]:
    """Return {code: submission_value} for the given DDF CT codelist."""
    payload = get_ddf_ct_rows()
    rows = payload.get("rows") or []
    return {
        str(r.get("code") or ""): str(r.get("submission_value") or "")
        for r in rows
        if r.get("codelist_code") == codelist_code and r.get("code")
    }


def get_ddf_ct_codelist_map_by_submission(codelist_code: str) -> Dict[str, str]:
    """Return {submission_value: code} for the given DDF CT codelist."""
    payload = get_ddf_ct_rows()
    rows = payload.get("rows") or []
    return {
        str(r.get("submission_value") or ""): str(r.get("code") or "")
        for r in rows
        if r.get("codelist_code") == codelist_code and r.get("submission_value")
    }


def get_ddf_ct_term(codelist_code: str, code: str) -> Optional[dict]:
    """Return the term row for the given DDF codelist_code + term code, or None."""
    if not code:
        return None
    payload = get_ddf_ct_rows()
    rows = payload.get("rows") or []
    for r in rows:
        if r.get("codelist_code") == codelist_code and r.get("code") == code:
            return r
    return None


def get_encounter_environment_sv(soa_id: int, code_uid: str):
    """Resolve the environmental setting submission value via CDISC Library."""
    if not code_uid:
        return None

    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        "SELECT code FROM code_association WHERE soa_id=? AND code_uid=?",
        (soa_id, code_uid),
    )
    row = cur.fetchone()
    conn.close()
    if not row:
        return None
    target_code = str(row[0]).strip()

    package_slug = get_latest_sdtm_ct_href()
    if not package_slug:
        return None

    url = (
        f"https://library.cdisc.org/api/mdr/ct/packages/"
        f"{package_slug}/codelists/{ENCOUNTER_ENVIRONMENTAL_SETTING_CODELIST}"
    )

    headers: dict[str, str] = {"Accept": "application/json"}
    subscription_key = os.environ.get("CDISC_SUBSCRIPTION_KEY")
    api_key = os.environ.get("CDISC_API_KEY") or subscription_key
    if subscription_key:
        headers["Ocp-Apim-Subscription-Key"] = subscription_key
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
        headers["api-key"] = api_key

    def _match_term(term: dict[str, Any]) -> str | None:
        term_id = next(
            (
                term.get(field)
                for field in (
                    "conceptId",
                    "concept_id",
                    "code",
                    "termCode",
                    "term_code",
                )
                if term.get(field)
            ),
            None,
        )
        if term_id and str(term_id).lower() == target_code.lower():
            submission = term.get("submissionValue") or term.get(
                "cdisc_submission_value"
            )
            if submission:
                return str(submission).strip()
        return None

    def _extract_terms(data: Any) -> List[dict]:
        if isinstance(data, list):
            return [t for t in data if isinstance(t, dict)]
        if isinstance(data, dict):
            if isinstance(data.get("terms"), list):
                return [t for t in data["terms"] if isinstance(t, dict)]
            embedded = data.get("_embedded", {})
            if isinstance(embedded, dict) and isinstance(embedded.get("terms"), list):
                return [t for t in embedded["terms"] if isinstance(t, dict)]
        return []

    try:
        resp = requests.get(url, headers=headers, timeout=_HTTP_TIMEOUT)
        if resp.status_code != 200:
            return None
        payload = resp.json() or {}
    except REMOTE_PAYLOAD_ERRORS:
        return None

    for term in _extract_terms(payload):
        submission = _match_term(term)
        if submission:
            return submission

    term_links = payload.get("_links", {}).get("terms") or []
    if isinstance(term_links, dict):
        term_links = [term_links]

    for link in term_links:
        href = link.get("href")
        if not href:
            continue
        if href.startswith("/"):
            href = f"https://library.cdisc.org{href}"
        try:
            term_resp = requests.get(href, headers=headers, timeout=_HTTP_TIMEOUT)
            if term_resp.status_code != 200:
                continue
            term_data = term_resp.json() or {}
        except REMOTE_PAYLOAD_ERRORS:
            continue
        submission = _match_term(term_data if isinstance(term_data, dict) else {})
        if submission:
            return submission

    return None


# Generic function to return submission value for provided codelist_code and code
def get_submission_value_for_code(soa_id: int, codelist_code: str, code_uid: str):
    """Resolve the environmental setting submission value via CDISC Library."""
    if not code_uid:
        return None

    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        "SELECT code FROM code_association WHERE soa_id=? AND code_uid=?",
        (soa_id, code_uid),
    )
    row = cur.fetchone()
    conn.close()
    if not row:
        return None
    target_code = str(row[0]).strip()

    package_slug = get_latest_sdtm_ct_href()
    if not package_slug:
        return None

    url = (
        f"https://library.cdisc.org/api/mdr/ct/packages/"
        f"{package_slug}/codelists/{codelist_code}"
    )

    headers: dict[str, str] = {"Accept": "application/json"}
    subscription_key = os.environ.get("CDISC_SUBSCRIPTION_KEY")
    api_key = os.environ.get("CDISC_API_KEY") or subscription_key
    if subscription_key:
        headers["Ocp-Apim-Subscription-Key"] = subscription_key
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
        headers["api-key"] = api_key

    def _match_term(term: dict[str, Any]) -> str | None:
        term_id = next(
            (
                term.get(field)
                for field in (
                    "conceptId",
                    "concept_id",
                    "code",
                    "termCode",
                    "term_code",
                )
                if term.get(field)
            ),
            None,
        )
        if term_id and str(term_id).lower() == target_code.lower():
            submission = term.get("submissionValue") or term.get(
                "cdisc_submission_value"
            )
            if submission:
                return str(submission).strip()
        return None

    def _extract_terms(data: Any) -> List[dict]:
        if isinstance(data, list):
            return [t for t in data if isinstance(t, dict)]
        if isinstance(data, dict):
            if isinstance(data.get("terms"), list):
                return [t for t in data["terms"] if isinstance(t, dict)]
            embedded = data.get("_embedded", {})
            if isinstance(embedded, dict) and isinstance(embedded.get("terms"), list):
                return [t for t in embedded["terms"] if isinstance(t, dict)]
        return []

    try:
        resp = requests.get(url, headers=headers, timeout=_HTTP_TIMEOUT)
        if resp.status_code != 200:
            return None
        payload = resp.json() or {}
    except REMOTE_PAYLOAD_ERRORS:
        return None

    for term in _extract_terms(payload):
        submission = _match_term(term)
        if submission:
            return submission

    term_links = payload.get("_links", {}).get("terms") or []
    if isinstance(term_links, dict):
        term_links = [term_links]

    for link in term_links:
        href = link.get("href")
        if not href:
            continue
        if href.startswith("/"):
            href = f"https://library.cdisc.org{href}"
        try:
            term_resp = requests.get(href, headers=headers, timeout=_HTTP_TIMEOUT)
            if term_resp.status_code != 200:
                continue
            term_data = term_resp.json() or {}
        except REMOTE_PAYLOAD_ERRORS:
            continue
        submission = _match_term(term_data if isinstance(term_data, dict) else {})
        if submission:
            return submission

    return None


def _collect_codelist_terms(payload: Any) -> List[dict]:
    """Return the term dicts from a CDISC Library codelist payload."""
    if isinstance(payload, list):
        return [t for t in payload if isinstance(t, dict)]
    if isinstance(payload, dict):
        if isinstance(payload.get("terms"), list):
            return [t for t in payload["terms"] if isinstance(t, dict)]
        embedded = payload.get("_embedded", {})
        if isinstance(embedded, dict) and isinstance(embedded.get("terms"), list):
            return [t for t in embedded["terms"] if isinstance(t, dict)]
    return []


def _load_codelist_options(
    cache: CachedResource, codelist: str, force: bool
) -> List[dict[str, str]]:
    """Fetch an SDTM CT codelist's terms as sorted dropdown options.

    Returns ``[{'conceptId', 'submissionValue', 'package'}, ...]``,
    cached in ``cache``. Terms without inline values are fetched one by
    one through their hrefs. Never raises; failures return ``[]``.
    """
    now = time.time()
    if not force and cache.is_fresh("options", now):
        return cache["options"]

    slug = get_latest_sdtm_ct_href()
    if not slug:
        cache.fail("missing slug", now, options=[])
        return []

    url = f"https://library.cdisc.org/api/mdr/ct/packages/{slug}/codelists/{codelist}"
    headers: dict[str, str] = {"Accept": "application/json"}
    subscription_key = os.environ.get("CDISC_SUBSCRIPTION_KEY")
    api_key = os.environ.get("CDISC_API_KEY") or subscription_key
    if subscription_key:
        headers["Ocp-Apim-Subscription-Key"] = subscription_key
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
        headers["api-key"] = api_key

    options: list[dict[str, str]] = []

    def _add_option(term: dict) -> None:
        concept = term.get("conceptId") or term.get("code") or term.get("termCode")
        submission = term.get("submissionValue") or term.get("cdisc_submission_value")
        if concept and submission:
            options.append(
                {
                    "conceptId": str(concept).strip(),
                    "submissionValue": str(submission).strip(),
                    "package": slug,
                }
            )

    try:
        resp = requests.get(url, headers=headers, timeout=_HTTP_TIMEOUT)
        if resp.status_code != 200:
            raise RuntimeError(f"HTTP {resp.status_code}")
        terms = _collect_codelist_terms(resp.json() or {})
        for term in terms:
            _add_option(term)
        if not options:
            for term in terms:
                href = term.get("href") or term.get("_href")
                if not href:
                    link_self = term.get("_links", {}).get("self", {})
                    href = (
                        link_self.get("href") if isinstance(link_self, dict) else None
                    )
                if not href:
                    continue
                if href.startswith("/"):
                    href = f"https://library.cdisc.org{href}"
                try:
                    t_resp = requests.get(href, headers=headers, timeout=_HTTP_TIMEOUT)
                except requests.RequestException:
                    continue
                if t_resp.status_code == 200:
                    _add_option(t_resp.json() or {})
        options.sort(key=lambda item: item["submissionValue"])
        cache.store(now, options=options)
    except (requests.RequestException, RuntimeError, ValueError) as exc:
        cache.fail(str(exc), now, options=[])
        options = []
    return options


def load_environmental_setting_options(force: bool = False) -> List[dict[str, str]]:
    """Encounter environmentalSettings options from the CDISC Library."""
    return _load_codelist_options(
        _env_setting_cache, ENCOUNTER_ENVIRONMENTAL_SETTING_CODELIST, force
    )


def load_contact_mode_options(force: bool = False) -> List[dict[str, str]]:
    """Encounter contactModes options from the CDISC Library."""
    return _load_codelist_options(
        _contact_mode_cache, ENCOUNTER_CONTACT_MODE_CODELIST, force
    )


# Allocators for the entities that can be embedded under several
# owners in the USDM output (see get_embedded_copy_uid).
_EMBEDDED_COPY_ALLOCATORS: Dict[str, Callable[[Any, int], str]] = {
    "TransitionRule_": get_next_transition_rule_uid,
    "GeographicScope_": get_next_geographic_scope_uid,
    "Code_": get_next_code_uid,
    "AliasCode_": get_next_alias_code_uid,
}


def _record_embedded_copy(
    cur: Any,
    soa_id: int,
    owner_uid: str,
    slot: str,
    source_uid: str,
    copy_uid: str,
) -> Optional[str]:
    """Record copy_uid for (owner_uid, slot, source_uid) and return the
    uid now recorded for that key, or None if copy_uid is already held
    by another key.

    Another export may record the same key or claim the same uid
    between our lookup and this insert. The insert then does nothing
    and the uid that export recorded is returned, instead of a UNIQUE
    error failing this export. A copy_uid drawn from the counter and
    not used leaves a gap, which is fine: uids are never reused.
    """
    cur.execute(
        "INSERT OR IGNORE INTO embedded_copy_uid"
        " (soa_id, owner_uid, slot, source_uid, copy_uid) VALUES (?,?,?,?,?)",
        (soa_id, owner_uid, slot, source_uid, copy_uid),
    )
    cur.execute(
        "SELECT copy_uid FROM embedded_copy_uid"
        " WHERE soa_id=? AND owner_uid=? AND slot=? AND source_uid=?",
        (soa_id, owner_uid, slot, source_uid),
    )
    row = cur.fetchone()
    return row[0] if row else None


def get_embedded_copy_uid(
    cur: Any,
    soa_id: int,
    owner_uid: str,
    slot: str,
    source_uid: str,
    claim: bool = False,
) -> str:
    """Return the uid of source_uid as embedded under owner_uid.slot.

    The workbench stores one TransitionRule or GeographicScope row that
    several owners use, but USDM embeds a copy under each owner and
    needs every id in the document to be unique. One embedding uses
    the stored uid; every other one gets its own {Entity}_N uid,
    allocated once and persisted in embedded_copy_uid so it is the
    same in every export.

    With claim, the owner takes the stored uid itself unless another
    owner has already claimed it. Claims are persisted too, so the
    stored uid stays with the first owner that took it.
    """
    cur.execute(
        "SELECT copy_uid FROM embedded_copy_uid"
        " WHERE soa_id=? AND owner_uid=? AND slot=? AND source_uid=?",
        (soa_id, owner_uid, slot, source_uid),
    )
    row = cur.fetchone()
    if row:
        return row[0]
    if claim:
        cur.execute(
            "SELECT 1 FROM embedded_copy_uid WHERE soa_id=? AND copy_uid=?",
            (soa_id, source_uid),
        )
        if cur.fetchone() is None:
            recorded = _record_embedded_copy(
                cur, soa_id, owner_uid, slot, source_uid, source_uid
            )
            if recorded:
                return recorded
    prefix = source_uid.rsplit("_", 1)[0] + "_"
    allocator = _EMBEDDED_COPY_ALLOCATORS.get(prefix)
    if allocator is None:
        raise ValueError(f"No uid allocator for embedded copy {source_uid!r}")
    recorded = _record_embedded_copy(
        cur, soa_id, owner_uid, slot, source_uid, allocator(cur, soa_id)
    )
    if recorded is None:
        raise sqlite3.IntegrityError(
            f"Could not record an embedded copy of {source_uid} under {owner_uid}"
        )
    return recorded


# embedded_copy_uid slot for the AliasCode wrapping a GeographicScope's
# location Code; see get_location_alias_code_uid.
LOCATION_ALIAS_SLOT = "code.AliasCode"


def get_location_alias_code_uid(
    cur: Any, soa_id: int, scope_uid: str, location_code_uid: str
) -> str:
    """Return the AliasCode uid wrapping a GeographicScope's location.

    The location is stored as one Code row; USDM wraps it in an
    AliasCode that has no row of its own. Its uid comes from the
    AliasCode counter on first export and is kept in embedded_copy_uid
    (owner scope_uid, slot LOCATION_ALIAS_SLOT), so it never repeats
    another AliasCode id and stays the same in every export.
    """
    cur.execute(
        "SELECT copy_uid FROM embedded_copy_uid"
        " WHERE soa_id=? AND owner_uid=? AND slot=? AND source_uid=?",
        (soa_id, scope_uid, LOCATION_ALIAS_SLOT, location_code_uid),
    )
    row = cur.fetchone()
    if row:
        return row[0]
    recorded = _record_embedded_copy(
        cur,
        soa_id,
        scope_uid,
        LOCATION_ALIAS_SLOT,
        location_code_uid,
        get_next_alias_code_uid(cur, soa_id),
    )
    if recorded is None:
        raise sqlite3.IntegrityError(
            f"Could not record the location AliasCode of {scope_uid}"
        )
    return recorded


def embed_with_owned_ids(
    cur: Any,
    soa_id: int,
    owner_uid: str,
    slot: str,
    obj: Optional[Dict[str, Any]],
    claim: bool = False,
) -> Optional[Dict[str, Any]]:
    """Return obj as embedded under owner_uid.slot, with every nested
    USDM id replaced by that owner's uid for it (get_embedded_copy_uid).
    When the owner claims the stored uid of obj, obj is returned as is.
    """
    if not obj:
        return obj
    top = get_embedded_copy_uid(cur, soa_id, owner_uid, slot, obj["id"], claim)
    if top == obj["id"]:
        return obj

    def _copy(node: Any) -> Any:
        if isinstance(node, list):
            return [_copy(v) for v in node]
        if not isinstance(node, dict):
            return node
        out = {k: _copy(v) for k, v in node.items()}
        if node.get("id") and node.get("instanceType"):
            out["id"] = (
                top
                if node is obj
                else get_embedded_copy_uid(cur, soa_id, owner_uid, slot, node["id"])
            )
        return out

    return _copy(obj)


# USDM v4 StudyRole code (codelist C215480) for "Sponsor".
SPONSOR_ROLE_CODE = "C70793"


def sponsor_org_uid(cur: Any, soa_id: int) -> str:
    """Return the organization_uid of the study sponsor, or ''.

    USDM v4 identifies the sponsor by role, not organization type:
    DDF00172 scopes the sponsor study identifier to "the organization
    for the sponsor study role", DDF00201 allows exactly one sponsor
    role and DDF00202 gives it exactly one organization. So the
    sponsor is the single organization of the role coded C70793.

    Returns '' when there is no sponsor role, or when its organization
    list does not name exactly one organization of this study; the
    USDM validator then reports the gap (DDF00201/DDF00202).
    """
    cur.execute(
        "SELECT r.role_uid, r.organization_ids FROM role r"
        " JOIN code c ON c.code_uid = r.code_uid AND c.soa_id = r.soa_id"
        " WHERE r.soa_id = ? AND c.code = ?"
        " ORDER BY r.order_index, r.id",
        (soa_id, SPONSOR_ROLE_CODE),
    )
    roles = cur.fetchall()
    if not roles:
        return ""
    if len(roles) > 1:
        logger.warning(
            "SOA %s has %d sponsor roles (DDF00201); using %s",
            soa_id,
            len(roles),
            roles[0][0],
        )
    role_uid, raw_org_ids = roles[0]
    try:
        org_ids = json.loads(raw_org_ids) if raw_org_ids else []
    except (TypeError, ValueError):
        logger.warning("Sponsor role %s has malformed organization_ids", role_uid)
        return ""
    if len(org_ids) != 1:
        return ""
    cur.execute(
        "SELECT 1 FROM organization WHERE soa_id = ? AND organization_uid = ?",
        (soa_id, org_ids[0]),
    )
    return org_ids[0] if cur.fetchone() else ""


# ---------------------------------------------------------------------------
# Spreadsheet safety (issue #476)
# ---------------------------------------------------------------------------

# A spreadsheet app runs a CSV cell starting with one of these as a
# formula (CSV / formula injection, CWE-1236).
FORMULA_PREFIXES = ("=", "+", "-", "@", "\t", "\r")


def csv_safe(value: Any) -> Any:
    """Return value with a leading ' if it is text a spreadsheet app
    would run as a formula; any other value unchanged.

    For report exports only. Dataset files read by other tools (SDTM
    trial design CSVs, the normalization pipeline) must keep their
    values as they are.
    """
    if isinstance(value, str) and value.startswith(FORMULA_PREFIXES):
        return "'" + value
    return value


def csv_safe_row(row: Any) -> Any:
    """csv_safe over every value of a DictWriter dict or a writer row."""
    if isinstance(row, dict):
        return {key: csv_safe(value) for key, value in row.items()}
    return [csv_safe(value) for value in row]


def defuse_xlsx_formulas(workbook: Any) -> None:
    """Store every formula cell of an openpyxl workbook as text.

    openpyxl stores a string starting with "=" as a formula. Exports
    never write formulas on purpose, so any formula came from data.
    The cell keeps its exact text. Call before the workbook is saved,
    e.g. on writer.book inside a pd.ExcelWriter block.
    """
    for worksheet in workbook.worksheets:
        for row in worksheet.iter_rows():
            for cell in row:
                if cell.data_type == "f":
                    cell.data_type = "s"
