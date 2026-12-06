"""Row-level quality checks and normalization rules for AEFS service requests."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Mapping


class ReasonCode(str, Enum):
    """Standardized row-check failure reason codes."""

    MISSING_REQ_NO = "MISSING_REQ_NO"
    DUPLICATE_REQ_NO = "DUPLICATE_REQ_NO"
    TEST_RECORD = "TEST_RECORD"
    MISSING_SITE = "MISSING_SITE"
    UNKNOWN_SITE = "UNKNOWN_SITE"
    INVALID_RAISED_ON = "INVALID_RAISED_ON"
    INVALID_COMPLETED_ON = "INVALID_COMPLETED_ON"
    COMPLETED_BEFORE_RAISED = "COMPLETED_BEFORE_RAISED"
    MISSING_COMPLETED_ON = "MISSING_COMPLETED_ON"
    COMPLETED_ON_NON_CLOSED = "COMPLETED_ON_NON_CLOSED"
    MISSING_PRIORITY = "MISSING_PRIORITY"
    UNKNOWN_PRIORITY = "UNKNOWN_PRIORITY"
    INVALID_STATUS = "INVALID_STATUS"
    INVALID_MOBILE = "INVALID_MOBILE"


REASON_DESCRIPTIONS: dict[ReasonCode, str] = {
    ReasonCode.MISSING_REQ_NO: "Request number (REQ_NO) is null or blank.",
    ReasonCode.DUPLICATE_REQ_NO: "Request number (REQ_NO) appears more than once in the batch or already exists in fact_requests.",
    ReasonCode.TEST_RECORD: "Row is a synthetic test entry (CATEGORY = 'TEST' or RESIDENT = 'TEST TEST').",
    ReasonCode.MISSING_SITE: "Site name (SITE) is null or blank and cannot be linked to a facility.",
    ReasonCode.UNKNOWN_SITE: "Site name (SITE) does not match any canonical site or known alias in dim_site.",
    ReasonCode.INVALID_RAISED_ON: "Raised timestamp (RAISED_ON) is missing or cannot be parsed into a valid datetime.",
    ReasonCode.INVALID_COMPLETED_ON: "Completed timestamp (COMPLETED_ON) is populated but cannot be parsed into a valid datetime.",
    ReasonCode.COMPLETED_BEFORE_RAISED: "Completed timestamp (COMPLETED_ON) is earlier than raised timestamp (RAISED_ON).",
    ReasonCode.MISSING_COMPLETED_ON: "Status is COMPLETED but the COMPLETED_ON timestamp is missing.",
    ReasonCode.COMPLETED_ON_NON_CLOSED: "COMPLETED_ON is populated even though status is not COMPLETED.",
    ReasonCode.MISSING_PRIORITY: "Priority (PRIORITY) is null or blank, preventing SLA tier assignment.",
    ReasonCode.UNKNOWN_PRIORITY: "Priority (PRIORITY) is not a recognized tier or alias (P1, P2, P3, Urgent, High).",
    ReasonCode.INVALID_STATUS: "Status (STATUS) is missing or outside the allowed values (COMPLETED, OPEN, ON HOLD, ASSIGNED).",
    ReasonCode.INVALID_MOBILE: "Mobile number (MOBILE) does not match a valid 10-digit numeric phone number.",
}

TIMESTAMP_FORMATS: tuple[str, ...] = (
    "%d-%m-%Y %H:%M",
    "%d-%m-%Y %H:%M:%S",
    "%d/%m/%y %I:%M %p",
    "%d/%m/%Y %H:%M",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d %H:%M:%S",
)

SITE_ALIASES: dict[str, str] = {
    "GROVE": "THE GROVE",
    "PALM COURT S-65": "PALM COURT",
    "ARAVALI HTS S-57": "ARAVALI HEIGHTS",
}

PRIORITY_ALIASES: dict[str, str] = {
    "P1": "P1",
    "URGENT": "P1",
    "P2": "P2",
    "HIGH": "P2",
    "P3": "P3",
}

VALID_STATUSES: frozenset[str] = frozenset({"COMPLETED", "OPEN", "ON HOLD", "ASSIGNED"})

CATEGORY_MAP: dict[str, str] = {
    "PLUMBING": "PLUMBING",
    "PLUMBING - LEAKAGE": "PLUMBING",
    "TAP LEAK": "PLUMBING",
    "SEEPAGE": "SEEPAGE",
    "ELECTRICAL": "ELECTRICAL",
    "ELECTRICAL - NO POWER IN FLAT": "ELECTRICAL",
    "MCB TRIPPING": "ELECTRICAL",
    "POWER FAILURE": "ELECTRICAL",
    "LIFT": "LIFT",
    "LIFT STUCK": "LIFT",
    "LIFT NOT WORKING": "LIFT",
    "INTERCOM": "INTERCOM",
    "CARPENTRY": "CARPENTRY",
    "PAINTING": "PAINTING",
    "PEST CONTROL": "PEST CONTROL",
    "VISITOR PASS": "VISITOR PASS",
    "AMENITY BOOKING": "AMENITY BOOKING",
}

_MOBILE_RE = re.compile(r"^\d{10}$")
_FLAT_TOWER_SLASH_RE = re.compile(r"^TOWER\s+(\S+)\s*/\s*(\S+)$", re.IGNORECASE)
_FLAT_DASH_RE = re.compile(r"^T?([A-Za-z0-9]+)-([A-Za-z0-9]+)$", re.IGNORECASE)


@dataclass(frozen=True)
class SiteTarget:
    """SLA targets and penalty configuration for a canonical site."""

    site_key: str
    site_name: str
    p1_hrs: int
    p2_hrs: int
    p3_hrs: int
    hours_basis: str
    p1_rate: float
    p2_rate: float
    p3_rate: float
    monthly_cap_rs: float

    def sla_for_priority(self, priority: str) -> tuple[int, float]:
        """Return (sla_target_hrs, penalty_rate_rs) for canonical priority P1/P2/P3."""
        mapping = {
            "P1": (self.p1_hrs, self.p1_rate),
            "P2": (self.p2_hrs, self.p2_rate),
            "P3": (self.p3_hrs, self.p3_rate),
        }
        return mapping[priority]


@dataclass(frozen=True)
class ValidatedRequest:
    """Normalized record ready for insertion into fact_requests."""

    req_no: str
    load_month: str
    raised_on: datetime
    completed_on: datetime | None
    category_raw: str
    category_norm: str
    site_key: str
    site_name: str
    status: str
    source: str
    resident: str
    mobile: str
    flat_raw: str
    tower: str | None
    unit_no: str | None
    is_common_area: bool
    priority_raw: str
    priority: str
    sla_target_hrs: int
    resolution_hrs: float | None
    sla_breached: bool
    penalty_rs: float


@dataclass(frozen=True)
class RejectedRequest:
    """Quarantined record ready for insertion into reject_requests."""

    row_num: int
    reason_code: ReasonCode
    reason_detail: str
    raw_row: dict[str, str]


def make_site_key(site_name: str) -> str:
    """Convert canonical site name into a deterministic uppercase slug key."""
    return re.sub(r"[^A-Z0-9]+", "_", site_name.strip().upper()).strip("_")


def parse_timestamp(value: str | None) -> datetime | None:
    """Parse an AEFS timestamp string across supported formats, or return None if empty."""
    cleaned = (value or "").strip()
    if not cleaned:
        return None
    for fmt in TIMESTAMP_FORMATS:
        try:
            return datetime.strptime(cleaned, fmt)
        except ValueError:
            continue
    raise ValueError(f"Unrecognized timestamp format: {cleaned!r}")


def parse_flat(flat_value: str | None) -> tuple[str, str | None, str | None, bool]:
    """Normalize flat identifier into (flat_raw, tower, unit_no, is_common_area)."""
    raw = (flat_value or "").strip()
    if raw.upper() == "COMMON":
        return raw, None, None, True
    match_slash = _FLAT_TOWER_SLASH_RE.match(raw)
    if match_slash:
        return raw, match_slash.group(1).upper(), match_slash.group(2).upper(), False
    match_dash = _FLAT_DASH_RE.match(raw)
    if match_dash:
        return raw, match_dash.group(1).upper(), match_dash.group(2).upper(), False
    return raw, None, raw or None, False


def normalize_category(category_value: str | None) -> tuple[str, str]:
    """Return (category_raw, category_norm)."""
    raw = (category_value or "").strip()
    upper = raw.upper()
    return raw, CATEGORY_MAP.get(upper, upper)


def _reject(
    row_num: int,
    reason_code: ReasonCode,
    detail: str,
    raw_row: dict[str, str],
) -> RejectedRequest:
    return RejectedRequest(
        row_num=row_num,
        reason_code=reason_code,
        reason_detail=detail,
        raw_row=raw_row,
    )


def validate_and_transform_row(
    raw_row: dict[str, str],
    *,
    row_num: int,
    load_month: str,
    site_targets: Mapping[str, SiteTarget],
    seen_req_nos: set[str],
) -> ValidatedRequest | RejectedRequest:
    """Run all row-level quality checks and return a clean fact row or reject record."""
    req_no = (raw_row.get("REQ_NO") or "").strip()
    if not req_no:
        return _reject(row_num, ReasonCode.MISSING_REQ_NO, "REQ_NO is empty.", raw_row)

    category_raw, category_norm = normalize_category(raw_row.get("CATEGORY"))
    resident = (raw_row.get("RESIDENT") or "").strip()
    if category_raw.upper() == "TEST" or resident.upper() == "TEST TEST":
        return _reject(
            row_num,
            ReasonCode.TEST_RECORD,
            f"Synthetic test row (CATEGORY={category_raw!r}, RESIDENT={resident!r}).",
            raw_row,
        )

    if req_no in seen_req_nos:
        return _reject(
            row_num,
            ReasonCode.DUPLICATE_REQ_NO,
            f"Duplicate REQ_NO {req_no!r}.",
            raw_row,
        )

    site_raw = (raw_row.get("SITE") or "").strip()
    if not site_raw:
        return _reject(row_num, ReasonCode.MISSING_SITE, "SITE is empty.", raw_row)

    canonical_site = SITE_ALIASES.get(site_raw.upper(), site_raw.upper())
    target = site_targets.get(canonical_site)
    if target is None:
        return _reject(
            row_num,
            ReasonCode.UNKNOWN_SITE,
            f"SITE {site_raw!r} is not in dim_site.",
            raw_row,
        )

    try:
        raised_on = parse_timestamp(raw_row.get("RAISED_ON"))
    except ValueError as exc:
        return _reject(row_num, ReasonCode.INVALID_RAISED_ON, str(exc), raw_row)
    if raised_on is None:
        return _reject(row_num, ReasonCode.INVALID_RAISED_ON, "RAISED_ON is empty.", raw_row)

    try:
        completed_on = parse_timestamp(raw_row.get("COMPLETED_ON"))
    except ValueError as exc:
        return _reject(row_num, ReasonCode.INVALID_COMPLETED_ON, str(exc), raw_row)

    status = (raw_row.get("STATUS") or "").strip().upper()
    if status not in VALID_STATUSES:
        return _reject(
            row_num,
            ReasonCode.INVALID_STATUS,
            f"Unexpected STATUS {raw_row.get('STATUS')!r}.",
            raw_row,
        )

    if status == "COMPLETED" and completed_on is None:
        return _reject(
            row_num,
            ReasonCode.MISSING_COMPLETED_ON,
            "STATUS is COMPLETED but COMPLETED_ON is empty.",
            raw_row,
        )

    if status != "COMPLETED" and completed_on is not None:
        return _reject(
            row_num,
            ReasonCode.COMPLETED_ON_NON_CLOSED,
            f"STATUS is {status} but COMPLETED_ON is populated.",
            raw_row,
        )

    if completed_on is not None and completed_on < raised_on:
        return _reject(
            row_num,
            ReasonCode.COMPLETED_BEFORE_RAISED,
            f"COMPLETED_ON ({completed_on.isoformat()}) precedes RAISED_ON ({raised_on.isoformat()}).",
            raw_row,
        )

    priority_raw = (raw_row.get("PRIORITY") or "").strip()
    if not priority_raw:
        return _reject(row_num, ReasonCode.MISSING_PRIORITY, "PRIORITY is empty.", raw_row)

    priority = PRIORITY_ALIASES.get(priority_raw.upper())
    if priority is None:
        return _reject(
            row_num,
            ReasonCode.UNKNOWN_PRIORITY,
            f"Unrecognized PRIORITY {priority_raw!r}.",
            raw_row,
        )

    mobile = (raw_row.get("MOBILE") or "").strip()
    if not _MOBILE_RE.match(mobile):
        return _reject(
            row_num,
            ReasonCode.INVALID_MOBILE,
            f"Invalid 10-digit MOBILE {mobile!r}.",
            raw_row,
        )

    seen_req_nos.add(req_no)

    sla_target_hrs, penalty_rate = target.sla_for_priority(priority)
    if completed_on is not None:
        resolution_hrs: float | None = round(
            (completed_on - raised_on).total_seconds() / 3600.0, 4
        )
        sla_breached = resolution_hrs > sla_target_hrs
        penalty_rs = float(penalty_rate) if sla_breached else 0.0
    else:
        resolution_hrs = None
        sla_breached = False
        penalty_rs = 0.0

    flat_raw, tower, unit_no, is_common_area = parse_flat(raw_row.get("FLAT"))
    source = (raw_row.get("SOURCE") or "").strip().upper()

    return ValidatedRequest(
        req_no=req_no,
        load_month=load_month,
        raised_on=raised_on,
        completed_on=completed_on,
        category_raw=category_raw,
        category_norm=category_norm,
        site_key=target.site_key,
        site_name=target.site_name,
        status=status,
        source=source,
        resident=resident,
        mobile=mobile,
        flat_raw=flat_raw,
        tower=tower,
        unit_no=unit_no,
        is_common_area=is_common_area,
        priority_raw=priority_raw,
        priority=priority,
        sla_target_hrs=sla_target_hrs,
        resolution_hrs=resolution_hrs,
        sla_breached=sla_breached,
        penalty_rs=penalty_rs,
    )
