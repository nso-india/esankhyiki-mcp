import sys
import os
import json
import re
import time
import yaml
from typing import Annotated, Dict, Any, Optional
from pydantic import Field
from fastmcp import FastMCP
from mospi.client import mospi
from observability.telemetry import TelemetryMiddleware

SWAGGER_DIR = os.path.join(os.path.dirname(__file__), "swagger")
DEFINITIONS_DIR = os.path.join(os.path.dirname(__file__), "definitions")


def load_definitions(dataset: str) -> Dict[int, Dict[str, str]]:
    """Load indicator definitions from JSON file, keyed by indicator_code."""
    filepath = os.path.join(DEFINITIONS_DIR, f"{dataset.lower()}_definitions.json")
    if not os.path.exists(filepath):
        return {}
    with open(filepath, "r", encoding="utf-8") as f:
        definitions = json.load(f)
    return {d["indicator_code"]: d for d in definitions}


def _apply_definitions(indicators: list, definitions: Dict) -> None:
    """In-place: add 'definition' field to each indicator dict from definitions map."""
    for indicator in indicators:
        code = indicator.get("indicator_code") or indicator.get("code")
        if code in definitions:
            indicator["definition"] = definitions[code].get("description", "")
            if not indicator.get("description") and definitions[code].get("name"):
                indicator["description"] = definitions[code]["name"]
        elif indicator.get("label"):
            indicator["definition"] = indicator["label"]


def enrich_indicators(result: Dict[str, Any], dataset: str) -> Dict[str, Any]:
    """Enrich indicator list with definitions from definitions/ folder.

    Handles all response structures:
    - result["data"] = flat list  (AISHE, GENDER, NFHS, ENVSTATS, RBI, NSS77, NSS76, NSS75E, HCES, TUS, EC)
    - result["indicators_by_frequency"] = dict of lists  (PLFS, ASUSE)
    - result["data"]["indicator"] = list  (NAS, ENERGY, CPIALRL)
    - result["indicator"] = list  (NSS78)
    """
    if dataset == "NSS77":
        ll_definitions = load_definitions(dataset)
        aidis_filepath = os.path.join(DEFINITIONS_DIR, "nss77_aidis_definitions.json")
        aidis_definitions: Dict[int, Dict[str, str]] = {}
        if os.path.exists(aidis_filepath):
            with open(aidis_filepath, "r", encoding="utf-8") as f:
                aidis_definitions = {d["indicator_code"]: d for d in json.load(f)}

        for indicator in result.get("data", []):
            code = indicator.get("indicator_code") or indicator.get("code")
            module = indicator.get("module", "land_livestock")
            definitions = aidis_definitions if module == "aidis" else ll_definitions
            if code in definitions:
                indicator["definition"] = definitions[code].get("description", "")
            elif indicator.get("description"):
                indicator["definition"] = indicator["description"]
        return result

    definitions = load_definitions(dataset)
    if not definitions:
        return result

    data = result.get("data")

    if isinstance(data, list):
        _apply_definitions(data, definitions)
    elif isinstance(data, dict) and "indicator" in data:
        _apply_definitions(data["indicator"], definitions)
    elif "indicators_by_frequency" in result:
        for items in result["indicators_by_frequency"].values():
            _apply_definitions(items, definitions)
    elif "indicator" in result and isinstance(result["indicator"], list):
        _apply_definitions(result["indicator"], definitions)

    return result


def log(msg: str):
    """Print to stderr to avoid interfering with stdio transport"""
    print(msg, file=sys.stderr)

# Initialize FastMCP server
mcp = FastMCP("MoSPI Data Server", version="2.3.0")

# Disable listChanged notifications - ChatGPT opens a persistent GET SSE stream
# when listChanged:true, waiting for notifications that never come in stateless mode,
# causing 424 errors. Setting to false tells ChatGPT not to subscribe.
mcp._mcp_server.notification_options.tools_changed = False
mcp._mcp_server.notification_options.prompts_changed = False
mcp._mcp_server.notification_options.resources_changed = False

# Add telemetry middleware for IP tracking and input/output capture
mcp.add_middleware(TelemetryMiddleware())


VALID_DATASETS = [
    "PLFS", "CPI", "IIP", "ISP", "ASI", "NAS", "WPI", "ENERGY",
    "AISHE", "ASUSE", "GENDER", "NFHS", "ENVSTATS", "RBI",
    "NSS77", "NSS78", "NSS76", "NSS75E", "NSS79", "CPIALRL", "HCES", "TUS", "UDISE", "MNRE", "NSS80","NSS73","NSS74", "NSS71", "NSS72", "NSS72T", "BMW", "SPPI", "IRRIGATION"
]

# Maps dataset key -> (swagger_yaml_file, endpoint_path)
# Swagger YAMLs are the single source of truth for valid API parameters.
DATASET_SWAGGER = {
    "PLFS": ("swagger_user_plfs.yaml", "/api/plfs/getData"),
    "CPI": ("swagger_user_cpi.yaml", "/api/cpi/getCPIIndex"),
    "CPI_GROUP": ("swagger_user_cpi.yaml", "/api/cpi/getCPIIndex"),
    "CPI_ITEM": ("swagger_user_cpi.yaml", "/api/cpi/getItemIndex"),
    "IIP": ("swagger_user_iip.yaml", "/api/iip/getIipData"),
    "ISP": ("swagger_user_isp.yaml", "/api/isp/getISPRecords"),
    "ASI": ("swagger_user_asi.yaml", "/api/asi/getASIData"),
    "NAS": ("swagger_user_nas.yaml", "/api/nas/getNASData"),
    "WPI": ("swagger_user_wpi.yaml", "/api/wpi/getWpiRecords"),
    "ENERGY": ("swagger_user_energy.yaml", "/api/energy/getEnergyRecords"),
    "AISHE": ("swagger_user_aishe.yaml", "/api/aishe/getAisheRecords"),
    "ASUSE": ("swagger_user_asuse.yaml", "/api/asuse/getAsuseRecords"),
    "GENDER": ("swagger_user_gender.yaml", "/api/gender/getGenderRecords"),
    "NFHS": ("swagger_user_nfhs.yaml", "/api/nfhs/getNfhsRecords"),
    "ENVSTATS": ("swagger_user_envstats.yaml", "/api/env/getEnvStatsRecords"),
    "RBI": ("swagger_user_rbi.yaml", "/api/rbi/getRbiRecords"),
    "NSS77": ("swagger_user_nss77.yaml", "/api/nss-77/getNss77Records"),
    "NSS78": ("swagger_user_nss78.yaml", "/api/nss-78/getNss78Records"),
    "NSS79": ("swagger_user_nss79.yaml", "/api/nss-79/getNSS79Records"),
    "CPIALRL": ("swagger_user_cpialrl.yaml", "/api/cpialrl/getCpialrlRecords"),
    "HCES": ("swagger_user_hces.yaml", "/api/hces/getHcesRecords"),
    "TUS": ("swagger_user_tus.yaml", "/api/tus/getTusRecords"),
    # "EC": ("swagger_user_ec.yaml", "/EC/filterDistrict6"),  # TEMP disabled: EC
    "UDISE": ("swagger_user_udise.yaml", "/api/udise/getUdiseRecords"),
    "MNRE": ("swagger_user_mnre.yaml", "/api/mnre/getDataByEnergy"),
    "NSS80": ("swagger_user_nss80.yaml", "/api/nss-80/getNSS80Records"),
    "NSS76": ("swagger_user_nss76.yaml", "/api/nss-76/getNss76Records"),
    "NSS75E": ("swagger_user_nss75e.yaml", "/api/nss-75/getNSS75Records"),
    "NSS73": ("swagger_user_nss73.yaml", "/api/nss-73/getNss73Records"),
    "NSS74": ("swagger_user_nss74.yaml", "/api/nss-74/getNss74Records"),
    "NSS71": ("swagger_user_nss71.yaml", "/api/nss-71/getNss71Records"),
    "NSS72": ("swagger_user_nss72.yaml", "/api/nss-72/getNss72HesdgRecords"),
    "NSS72T": ("swagger_user_nss72t.yaml", "/api/nss-72t/getNss72TourismRecords"),
    "BMW": ("swagger_user_bmw.yaml", "/api/bmw/getRecords"),
    "SPPI": ("swagger_user_sppi.yaml", "/api/sppi/get-records"),
    "IRRIGATION": ("swagger_user_irrigation.yaml", "/api/irrigation/getIrrigationData")
}
# PLFS indicator codes that are not offered (not shown on the MoSPI portal).
# Their rows may still exist in the DB, but the server never lists, describes or serves them.
PLFS_HIDDEN_INDICATORS = {5}


def _plfs_hidden_error(indicator_code) -> Optional[dict]:
    """Error dict if indicator_code is a hidden PLFS indicator, else None."""
    try:
        code = int(str(indicator_code).split(",")[0])
    except (TypeError, ValueError):
        return None
    if code in PLFS_HIDDEN_INDICATORS:
        return {
            "error": f"PLFS indicator_code={code} is not available.",
            "suggestion": "Annual PLFS indicators are 1, 2, 3, 4, 6, 7, 8. "
                          "Call get_indicators(dataset='PLFS') for the list.",
        }
    return None

# NAS base years that are not offered to users (TEMP restricted, like EC). The rows stay in the DB,
# but the server never lists them or serves metadata/data for them. Empty the set to offer them again.
NAS_HIDDEN_BASE_YEARS = {"2011-12"}


def _nas_hidden_base_year_error(base_year) -> Optional[dict]:
    """Error dict if base_year is a hidden NAS base year, else None."""
    if base_year is None or str(base_year).strip() not in NAS_HIDDEN_BASE_YEARS:
        return None
    return {
        "error": f"NAS base_year='{str(base_year).strip()}' is not available.",
        "suggestion": "Call get_indicators(dataset='NAS') for the base years that are available.",
        "statusCode": False,
    }


# Datasets that require indicator_code in get_data
DATASETS_REQUIRING_INDICATOR = [
    "PLFS", "NAS", "AISHE", "ASUSE", "GENDER", "NFHS", "ENVSTATS",
    "NSS77", "NSS78", "NSS76", "NSS75E", "NSS79", "CPIALRL", "HCES", "TUS", "UDISE", "MNRE", "NSS80","NSS73","NSS74","NSS71","NSS72","NSS72T", "BMW", "IRRIGATION"
]


def _resolve_swagger_parameters(spec: dict, endpoint_path: str) -> list:
    """Load GET parameters for an endpoint, resolving component $ref entries."""
    raw_params = (
        spec.get("paths", {})   
        .get(endpoint_path, {})
        .get("get", {})
        .get("parameters", [])
    )
    components = spec.get("components", {}).get("parameters", {})
    resolved = []
    for param in raw_params:
        if isinstance(param, dict) and "$ref" in param:
            ref_key = param["$ref"].split("/")[-1]
            component = components.get(ref_key)
            if component:
                resolved.append(component)
        else:
            resolved.append(param)
    return resolved


def _merge_param_definitions(*param_lists: list) -> list:
    """Merge swagger parameter lists, keeping the first definition for each name."""
    merged = []
    seen = set()
    for params in param_lists:
        for param in params:
            name = param.get("name")
            if name and name not in seen:
                merged.append(param)
                seen.add(name)
    return merged


def get_swagger_param_definitions(dataset: str) -> list:
    """Load full param definitions from swagger spec for a dataset."""
    dataset_upper = dataset.upper()
    if dataset_upper not in DATASET_SWAGGER:
        return []
    yaml_file, endpoint_path = DATASET_SWAGGER[dataset_upper]
    swagger_path = os.path.join(SWAGGER_DIR, yaml_file)
    if not os.path.exists(swagger_path):
        return []
    with open(swagger_path, "r") as f:
        spec = yaml.safe_load(f)
    params = _resolve_swagger_parameters(spec, endpoint_path)

    if dataset_upper == "NSS77":
        aidis_path = os.path.join(SWAGGER_DIR, "swagger_user_nss77_aidis.yaml")
        if os.path.exists(aidis_path):
            with open(aidis_path, "r") as f:
                aidis_spec = yaml.safe_load(f)
            aidis_params = _resolve_swagger_parameters(
                aidis_spec, "/api/nss-77/getNss77AidisRecords"
            )
            params = _merge_param_definitions(params, aidis_params)

    return params


def get_swagger_params(dataset: str) -> list:
    """Get list of valid param names for a dataset from swagger."""
    return [p["name"] for p in get_swagger_param_definitions(dataset)]


# O-15: value lists for the tool schemas, read from VALID_DATASETS and the swagger YAMLs (not hard-coded),
# so a new dataset or base year in a swagger shows up in the schema after a restart.
def _swagger_enums(param: str) -> Dict[str, list]:
    """{dataset: [enum values]} of a swagger param, for the datasets whose swagger lists them."""
    out = {}
    for ds in VALID_DATASETS:
        try:
            defs = get_swagger_param_definitions(ds)
        except Exception as e:  # a broken swagger must not stop the server from starting
            log(f"[schema] skipped {ds} swagger while building '{param}' list: {e}")
            continue
        for d in defs:
            enum = (d.get("schema") or {}).get("enum")
            if d.get("name") == param and enum:
                out[ds] = [str(v) for v in enum]
    return out


def _enum_text(param: str) -> str:
    """'CPI: 2024, 2012; IIP: 2022-23, ...' for a tool parameter description."""
    return "; ".join(f"{ds}: {', '.join(v)}" for ds, v in _swagger_enums(param).items())


def _enum_values(param: str) -> list:
    """All enum values of a swagger param across datasets (for a single-dataset param like IIP frequency)."""
    return sorted({v for vals in _swagger_enums(param).values() for v in vals})


# Only the enum is set here: a Field description would replace each tool's own docstring text for dataset.
DatasetArg = Annotated[str, Field(json_schema_extra={"enum": VALID_DATASETS})]


def validate_filters(dataset: str, filters: Dict[str, Any]) -> Dict[str, Any]:
    """
    Validate filters against swagger spec for a dataset.
    Checks for unknown params and missing required params.
    """
    param_defs = get_swagger_param_definitions(dataset)
    if not param_defs:
        return {"valid": True}  # Can't validate, pass through

    valid_params = [p["name"] for p in param_defs]

    # Check for unknown params
    invalid = [k for k in filters.keys() if k not in valid_params]
    if invalid:
        return {
            "valid": False,
            "invalid_params": invalid,
            "valid_params": valid_params,
            "hint": f"Invalid params: {invalid}. Valid params: {valid_params}."
        }

    # Check for missing required params (exclude Format - auto-handled by client)
    missing = [
        p["name"] for p in param_defs
        if p.get("required") and p["name"] != "Format" and p["name"] not in filters
    ]
    if missing:
        return {
            "valid": False,
            "missing_required": missing,
            "hint": f"Missing required params: {missing}."
        }

    return {"valid": True}


def _check_empty_metadata(result, dataset, **params):
    """Annotate metadata result if upstream returned empty filter values."""
    data = result.get("filter_values", result.get("data", {}))
    if isinstance(data, dict):
        inner = data.get("data", data)
        if isinstance(inner, dict):
            values = [v for v in inner.values() if isinstance(v, list)]
            is_empty = (not inner) or (values and all(len(v) == 0 for v in values))
        else:
            is_empty = False
    else:
        is_empty = False

    if is_empty:
        param_str = ", ".join(f"{k}={v}" for k, v in params.items() if v is not None)
        result["troubleshooting"] = (
            f"The upstream API returned empty filter values for {dataset} "
            f"with {param_str}. This usually means the parameter values are "
            "out of range. Check get_indicators() for valid codes."
        )
        result["suggestion"] = f"Call get_indicators(dataset='{dataset}') to verify valid indicator codes."
    return result


def _safe_int(value, param_name: str):
    """Validate and coerce a value to int. Returns (int_value, None) or (None, error_dict)."""
    if value is None:
        return None, None
    try:
        return int(value), None
    except (ValueError, TypeError):
        return None, {"error": f"{param_name} must be an integer, got: {value!r}"}


def transform_filters(filters: Dict[str, Any]) -> Dict[str, str]:
    """
    Transform filters: skip None values and convert all values to strings.
    Float-integers (1.0, 10.0) are converted to int first to avoid API rejections.
    """
    result = {}
    for k, v in filters.items():
        if v is None:
            continue
        if isinstance(v, float) and v.is_integer():
            v = int(v)
        result[k] = str(v)
    return result

# Datasets whose API ignores the year filter (interim, until the API applies it):
# dataset -> (filter name, row field, API max limit). get_data fetches every page
# and keeps only the rows of the requested years.
YEAR_FILTER_WORKAROUND = {
    "SPPI": ("financial_year", "financial_year", 100),
    "BMW": ("year", "year", 200),
}

# Datasets whose data API gives HTTP 500 for a comma-separated value of a filter (interim, until the
# API accepts it): dataset -> filter name. get_data makes one API call per value and merges the rows.
SPLIT_MULTI_VALUE_PARAMS = {
    "NAS": "indicator_code",
}
# Filter names that differ from the API name (e.g. a spelling mistake in the DB/API):
# dataset -> {name the user may send: name the API expects}. get_data renames them before validation.
PARAM_ALIASES = {
    "NSS77": {
        "land_possessed_hosehold_code": "land_possessed_household_code",
        "expenditure_receipt_code": "expenditure_recipt_code",
        "expenses_receipt_code": "expenses_recipt_code",
    },
    "NSS73": {
        "gva_per_worker_code": "normal_working_hours_in_a_day_code",
        "normal_working_hours_code": "normal_working_hours_in_a_day_code",
    },
    "RBI": {
        "month": "month_code",
        "quarter": "quarter_code",
    },
}

# Text filters the API accepts only in the exact swagger spelling (other spellings give HTTP 500):
# dataset -> filter names. get_data maps 'Annual' / 'annually' to the swagger value 'Annually'
# before the call; the allowed values are read from the swagger enum, not from this code.
SWAGGER_ENUM_NORMALIZE = {
    "NAS": ["frequency_code"],
}


def _normalize_enum_filters(dataset: str, filters: Dict[str, str]):
    """Rewrite text values of SWAGGER_ENUM_NORMALIZE filters to the swagger enum spelling, in place.

    Numeric values (e.g. NAS frequency_code 1/2) are sent unchanged, as the API accepts them.
    A text value matches an enum value if it is the same ignoring case, or the start of it
    ('Annual' -> 'Annually'). Returns (note, error): note lists rewritten values, error is set
    when a value matches no enum value (or more than one), so no call is sent upstream.
    """
    names = SWAGGER_ENUM_NORMALIZE.get(dataset)
    if not names:
        return None, None
    enums = {d.get("name"): [str(v) for v in ((d.get("schema") or {}).get("enum") or [])]
             for d in get_swagger_param_definitions(dataset)}
    changed = {}
    for name in names:
        allowed = enums.get(name)
        if not allowed or not filters.get(name):
            continue
        out = []
        for token in (t.strip() for t in filters[name].split(",")):
            if not token or token.isdigit() or token in allowed:
                out.append(token)
                continue
            hits = [a for a in allowed if a.lower() == token.lower()] or \
                   [a for a in allowed if a.lower().startswith(token.lower())]
            if len(hits) != 1:
                return None, {
                    "error": f"Invalid value for {name}: {token!r}.",
                    "valid_values": allowed,
                    "suggestion": f"Pass {name} as one of {allowed} (exact spelling).",
                }
            changed[token] = hits[0]
            out.append(hits[0])
        filters[name] = ",".join(out)
    note = ", ".join(f"'{a}' was sent as '{b}'" for a, b in changed.items())
    return (note or None), None


def _get_data_per_value(api_dataset: str, filters: Dict[str, str], param: str, values: list) -> Dict[str, Any]:
    """Call the API once per value of param and merge the rows (meta_data: totalRecords summed,
    totalPages the largest). Values that fail are listed in '<param>_errors'; if all fail, the
    first error is returned."""
    values = list(dict.fromkeys(values))  # drop repeated values
    rows, total, pages, errors, first_error = [], 0, 1, {}, None
    for value in values:
        res = mospi.get_data(api_dataset, dict(filters, **{param: value}))
        if not isinstance(res, dict) or ("error" in res and "msg" not in res):
            errors[value] = res.get("error") if isinstance(res, dict) else str(res)
            first_error = first_error or res
            continue
        if isinstance(res.get("data"), list) and res["data"]:
            rows.extend(res["data"])
            meta = res.get("meta_data") or {}
            total += int(meta.get("totalRecords") or len(res["data"]))
            pages = max(pages, int(meta.get("totalPages") or 1))
    if not rows:
        if len(errors) == len(values):
            return first_error if isinstance(first_error, dict) else {"error": str(first_error)}
        result = {"data": [], "msg": "No Data Found", "statusCode": True}
    else:
        result = {"data": rows,
                  "meta_data": {"page": int(filters.get("page", 1) or 1), "totalRecords": total,
                                "totalPages": pages, "recordPerPage": len(rows)},
                  "msg": "Data fetched successfully", "statusCode": True}
    if errors:
        result[f"{param}_errors"] = errors
    result[f"{param}_note"] = (f"The API takes one {param} at a time, so it was called once for each of "
                               f"{','.join(values)} and the rows were merged.")
    return result


def _normalize_year(value: str) -> str:
    """'2026-2027', '2026/27', 'FY 2026-27' -> '2026-27'; anything else (e.g. '2016') unchanged."""
    v = value.strip()
    m = re.match(r"^(?:FY\s*)?(\d{4})\s*[-/]\s*(\d{2}|\d{4})$", v, re.IGNORECASE)
    return f"{m.group(1)}-{m.group(2)[-2:]}" if m else v

def _isp_sector_codes() -> tuple:
    """(All-India ISP code, other broad_sub_sector codes), read from the ISP filter API (cached)."""
    meta = _cached(("ISP", "filters"), lambda: mospi.get_isp_filters(frequency_code=2, base_year="2024-25"))
    codes = [str(d["broad_sub_sector_code"]) for d in _iter_dicts(meta) if "broad_sub_sector_code" in d]
    all_india = _codes_named(meta, "broad_sub_sector_code", {"all india isp", "all india"})
    ai = all_india[0] if all_india else None
    return ai, sorted((c for c in set(codes) if c != ai), key=int)

# ENVSTATS: get_metadata lists the filter values under names without _code (state, sub_indicator,
# wetland_area_type, ...); the API takes the same names with _code (state_code, wetland_area_type_code),
# as the MoSPI portal sends them. get_data adds the suffix.
def _envstats_rename_filters(filters: Dict[str, str]) -> Dict[str, str]:
    """Rename get_metadata filter names to the API names, in place. Returns {old: new}."""
    valid = set(get_swagger_params("ENVSTATS"))
    renamed = {}
    for key in list(filters):
        if key in valid:
            continue
        new = f"{key}_code"
        if new in valid and new not in filters:
            filters[new] = filters.pop(key)
            renamed[key] = new
    return renamed


def _energy_normalize_filters(filters: Dict[str, str]) -> None:
    """Map legacy Energy query params to the current getEnergyRecords schema (in place)."""
    if "types_of_flow_of_energy_code" not in filters:
        legacy = filters.pop("use_of_energy_balance_code", None)
        if legacy is not None:
            legacy_s = str(legacy).strip().lower()
            if legacy_s in ("1", "supply"):
                filters["types_of_flow_of_energy_code"] = "2"
            elif legacy_s in ("2", "consumption"):
                filters["types_of_flow_of_energy_code"] = "3"
    if "financial_year" not in filters:
        if filters.get("financial_year_code"):
            filters["financial_year"] = filters.pop("financial_year_code")
        elif filters.get("year"):
            filters["financial_year"] = filters.pop("year")
    else:
        filters.pop("financial_year_code", None)
    if "commodity_code" not in filters and filters.get("energy_commodities_code"):
        filters["commodity_code"] = filters.pop("energy_commodities_code")
    if filters.get("energy_sub_commodities_code") and "commodity_code" not in filters:
        filters["commodity_code"] = filters.pop("energy_sub_commodities_code")
    if "major_consuming_sector_code" not in filters and filters.get("end_use_sector_code"):
        filters["major_consuming_sector_code"] = filters.pop("end_use_sector_code")
    if "sub_sector_code" not in filters and filters.get("end_use_sub_sector_code"):
        filters["sub_sector_code"] = filters.pop("end_use_sub_sector_code")


def _envstats_hidden_error(indicator_code) -> Optional[dict]:
    """Error dict if the ENVSTATS indicator is not shown on the MoSPI portal, else None.

    The portal lists only viz_status=Active indicators; the list is read from the API (cached),
    so it follows the DB. If the list can't be read, nothing is blocked.
    """
    meta = _cached(("ENVSTATS", "indicators"), mospi.get_envstats_indicators)
    codes = {str(d["indicator_code"]) for d in _iter_dicts(meta) if "indicator_code" in d}
    code = str(indicator_code).split(",")[0].strip()
    if codes and code and code not in codes:
        return {
            "error": f"ENVSTATS indicator_code={code} is not available.",
            "suggestion": "Call get_indicators(dataset='ENVSTATS') for the indicators shown on the MoSPI portal.",
        }
    return None

# All-India state code per dataset (datasets without one are not listed).
ALL_INDIA_CODE = {
    "PLFS": "99", "ASI": "99", "NFHS": "99", "GENDER": "99",
    "CPIALRL": "99", "HCES": "99", "NSS72": "99",
    "NAS": "37", "AISHE": "37", "ASUSE": "37", "NSS71": "37", "NSS73": "37",
    "NSS74": "37", "NSS76": "37", "NSS77": "37", "NSS78": "37",
    "NSS79": "37", "NSS80": "37", "TUS": "37",
    "MNRE": "36", "NSS72T": "36",
    "IRRIGATION": "34",
    "NSS75E": "39", 
# CPI: All-India code depends on base_year and is read from CPI metadata (see _all_india_code)
}
# ---------------------------------------------------------------------------
# Live metadata helpers: codes are read from the MoSPI filter APIs (cached),
# so the server follows the DB instead of hard-coded code tables.
# ---------------------------------------------------------------------------
_META_CACHE: Dict[tuple, tuple] = {}
_META_TTL_SECONDS = 6 * 3600
_ALL_INDIA_NAMES = {"all india"}


def _cached(key: tuple, fetch):
    """Return fetch() and cache successful results for _META_TTL_SECONDS."""
    hit = _META_CACHE.get(key)
    if hit and time.time() - hit[0] < _META_TTL_SECONDS:
        return hit[1]
    value = fetch()
    if isinstance(value, dict) and not value.get("error"):
        _META_CACHE[key] = (time.time(), value)
    return value


def _iter_dicts(obj):
    """Yield every dict nested anywhere inside a metadata response."""
    if isinstance(obj, dict):
        yield obj
        for v in obj.values():
            yield from _iter_dicts(v)
    elif isinstance(obj, list):
        for v in obj:
            yield from _iter_dicts(v)


def _codes_named(meta, code_key: str, names) -> list:
    """Codes under code_key whose sibling text field equals one of names (case-insensitive)."""
    wanted = {n.lower() for n in names}
    return [str(d[code_key]) for d in _iter_dicts(meta)
            if code_key in d and any(isinstance(v, str) and " ".join(v.split()).lower() in wanted
                                     for k, v in d.items() if k != code_key)]


def _cpi_meta(base_year: str, level: str = "Group"):
    return _cached(("CPI", str(base_year), level),
                   lambda: mospi.get_cpi_filters(base_year=str(base_year), level=level, series_code="Current"))


def _cpi_latest_base_year() -> Optional[str]:
    """Latest CPI base year, read from the base-year API."""
    meta = _cached(("CPI", "base_years"), mospi.get_cpi_base_years)
    years = [str(d["base_year"]) for d in _iter_dicts(meta) if str(d.get("base_year", "")).isdigit()]
    return max(years, key=int) if years else None


def _cpi_all_india_code(base_year: str) -> Optional[str]:
    """All-India state_code for a CPI base year, read from its metadata."""
    codes = _codes_named(_cpi_meta(base_year), "state_code", _ALL_INDIA_NAMES)
    return codes[0] if codes else None


def _cpi_state_codes(base_year: str) -> set:
    return {str(d["state_code"]) for d in _iter_dicts(_cpi_meta(base_year)) if "state_code" in d}


def _cpi_groups_under_division(base_year: str) -> Dict[str, dict]:
    """Groups that sit under a division (hierarchical base years), keyed by group_code."""
    return {str(d["group_code"]): d for d in _iter_dicts(_cpi_meta(base_year))
            if "group_code" in d and "division_code" in d
            and "class_code" not in d and "sub_class_code" not in d}


def _cpi_group_coicop(base_year: str) -> Dict[str, str]:
    """{COICOP group code (e.g. '01.1'): metadata group_code (e.g. '1')} for a base year whose groups
    sit under divisions. The metadata gives only the id and name of a group and the data rows give
    only its code and name, so one data query (all groups, All India, latest year) links them by name.
    Nothing is hard-coded; the result is cached."""
    by_group = _cpi_groups_under_division(base_year)
    if not by_group:
        return {}

    def fetch():
        meta = _cpi_meta(base_year)
        years = sorted({str(d["year"]) for d in _iter_dicts(meta) if str(d.get("year", "")).isdigit()})
        all_india = _cpi_all_india_code(base_year)
        combined = _codes_named(meta, "sector_code", {"combined"})
        params = {"base_year": str(base_year), "series": "Current", "limit": "100",
                  "group_code": ",".join(sorted(by_group, key=int))}
        if years:
            params["year"] = years[-1]
        if all_india:
            params["state_code"] = all_india
        if combined:
            params["sector_code"] = combined[0]
        by_name = {" ".join(str(d.get("group_name", "")).split()).lower(): g for g, d in by_group.items()}
        found, page = {}, 1
        while True:
            res = mospi.get_data("CPI_Group", dict(params, page=str(page)))
            if not isinstance(res, dict) or not isinstance(res.get("data"), list):
                return res if isinstance(res, dict) else {"error": "unexpected CPI response"}
            for r in res["data"]:
                if isinstance(r, dict) and r.get("group") and r.get("class") is None and r.get("code"):
                    gid = by_name.get(" ".join(str(r["group"]).split()).lower())
                    if gid:
                        found[str(r["code"])] = gid
            last = int((res.get("meta_data") or {}).get("totalPages") or 1)
            if len(found) >= len(by_group) or page >= last:
                return {"map": found}
            page += 1

    res = _cached(("CPI", "group_coicop", str(base_year)), fetch)
    return res.get("map", {}) if isinstance(res, dict) else {}

def _rbi_dimension(meta, key: str) -> list:
    """First list of values stored under `key` anywhere in an RBI metadata reply (e.g. 'year', 'month')."""
    for d in _iter_dicts(meta):
        if isinstance(d.get(key), list):
            return [v for v in d[key] if isinstance(v, dict) and "id" in v]
    return []


def _rbi_latest_period(sub_indicator_code: str, filters: Dict[str, str]) -> Optional[str]:
    """Latest period with RBI data for this indicator, e.g. 'June 2025' or '2024-25'.

    Years and months come from the RBI metadata (cached), not from the code: the latest year is the
    highest year id, and for monthly series each month of that year is tried from the last one back
    until a row is found. So the answer follows the DB when new data is loaded.
    """
    code = str(sub_indicator_code).split(",")[0].strip()
    if not code.isdigit():
        return None
    meta = _cached(("RBI", "filters", code), lambda: mospi.get_rbi_filters(sub_indicator_code=int(code)))
    years = [str(y["id"]) for y in _rbi_dimension(meta, "year")]
    if not years:
        return None
    latest = max(years)
    # Keep the caller's other filters (currency, type, ...) so the period found matches the question
    keep = {k: v for k, v in filters.items()
            if k not in ("year", "month", "month_code", "quarter", "quarter_code", "period", "page", "limit")}
    months = sorted(_rbi_dimension(meta, "month"), key=lambda m: int(m["id"]), reverse=True)
    for m in months:
        res = mospi.get_data("RBI", dict(keep, year=latest, month_code=str(m["id"])))
        if isinstance(res, dict) and isinstance(res.get("data"), list) and res["data"]:
            return f"{m.get('label', m['id'])} {latest}"
    return latest


def _sppi_latest_period() -> Optional[tuple]:
    """(latest financial_year, its quarters) read from the SPPI data (cached), so new quarters need no code change."""
    def fetch():
        rows, page = [], 1
        while True:
            res = mospi.get_data("SPPI", {"sppi_code": "1,2,3,4,5,6,7,8,9,10", "limit": "100", "page": str(page)})
            if not isinstance(res, dict) or not isinstance(res.get("data"), list):
                return res if isinstance(res, dict) else {"error": "unexpected SPPI response"}
            rows.extend(res["data"])
            if page >= int((res.get("meta_data") or {}).get("totalPages") or 1):
                return {"data": rows}
            page += 1

    meta = _cached(("SPPI", "periods"), fetch)
    rows = [r for r in meta.get("data", []) if isinstance(r, dict)
            and r.get("index") is not None and r.get("financial_year")]
    if not rows:
        return None
    latest = max(str(r["financial_year"]) for r in rows)
    quarters = sorted({str(r["quarter"]) for r in rows
                       if str(r["financial_year"]) == latest and r.get("quarter")})
    return latest, quarters

_ALL_INDIA_WORDS = {"all", "all india", "all_india", "allindia", "india", "national"}
_STATE_PARAMS = ("state_code", "state_ut_code", "state")


def _all_india_code(dataset: str, filters: Dict[str, Any]) -> Optional[str]:
    """Return this dataset's All-India code, or None if it has none."""
    if dataset.startswith("CPI_"):  # CPI_GROUP / CPI_ITEM after auto-routing
        base_year = filters.get("base_year") or _cpi_latest_base_year()
        return _cpi_all_india_code(base_year) if base_year else None
    return ALL_INDIA_CODE.get(dataset)


def resolve_all_india(dataset: str, filters: Dict[str, str]) -> Optional[str]:
    """Rewrite state='all_india' to the dataset's real code, in place.

    Returns a note when it rewrote a value, or a warning when an explicit code
    is All India in another dataset but a real place in this one.
    """
    valid = {p["name"] for p in get_swagger_param_definitions(dataset)}
    param = next((p for p in _STATE_PARAMS if p in valid and p in filters), None)
    if param is None:
        return None
    code = _all_india_code(dataset, filters)
    parts = [s.strip() for s in str(filters[param]).split(",")]
    if any(p.lower() in _ALL_INDIA_WORDS for p in parts):
        if code is None:
            return f"{dataset} has no All-India row; omit {param} or pick states."
        filters[param] = ",".join(code if p.lower() in _ALL_INDIA_WORDS else p for p in parts)
        return f"{param}='all_india' was mapped to {code} (All India in {dataset})."
    others = set(ALL_INDIA_CODE.values()) | {"1", "99"}
    # CPI: an All-India code from another base year that does not exist in this base year's
    # state list can only mean All India, so map it to this base year's code (both from metadata).
    if dataset.startswith("CPI_") and code:
        known = _cpi_state_codes(filters.get("base_year", ""))
        stale = [p for p in parts if p in others and p != code and known and p not in known]
        if stale:
            filters[param] = ",".join(code if p in stale else p for p in parts)
            return (f"{param}={','.join(stale)} is not a state code in CPI base_year {filters.get('base_year')}; "
                    f"it was mapped to {code} (All India in this base year).")
    clash = [p for p in parts if p in others and p != code]
    if clash:
        # Informational only: the code is used as given (a state/UT in this dataset).
        return (f"{param}={','.join(clash)} was used as a state/UT code of {dataset}; "
                "All-India codes differ between datasets. "
                + (f"For the All-India figure use {param}={code} or {param}='all_india'."
                   if code else "This dataset has no All-India row."))
    return None

# PLFS stores annual calendar years as "PLFS YYYY" but quarterly/monthly years as plain "YYYY".
# Accepts "2024", "PLFS 2024", "plfs2024", "PLFS-2024" etc.; Agriculture Years "YYYY-YY" never match.
_PLFS_CALENDAR_YEAR_RE = re.compile(r"^(?:PLFS[\s_-]*)?(\d{4})$", re.IGNORECASE)


def _normalize_plfs_year(filters: Dict[str, str]) -> Dict[str, str]:
    """
    Rewrite PLFS year values in place to the format the API stores for the given frequency_code.

    frequency_code=1 (Annual):    "2024" / "plfs 2024" -> "PLFS 2024"; "2023-24" unchanged.
    frequency_code=2 or 3:        "PLFS 2024" -> "2024"; "2024" unchanged.
    Comma-separated values are normalized one by one.

    Returns a dict {original_value: normalized_value} for the values that changed (empty if none).
    """
    raw = filters.get("year")
    if not raw:
        return {}

    frequency_code = str(filters.get("frequency_code", "")).strip()
    normalized = []
    changed = {}
    for token in (t.strip() for t in str(raw).split(",")):
        if not token:
            continue
        new_token = token
        match = _PLFS_CALENDAR_YEAR_RE.match(token)
        if match:
            yyyy = match.group(1)
            new_token = f"PLFS {yyyy}" if frequency_code == "1" else yyyy
        if new_token != token:
            changed[token] = new_token
        normalized.append(new_token)

    filters["year"] = ",".join(normalized)
    return changed


def _plfs_year_kind(value: str) -> str:
    """'calendar' for 'PLFS YYYY', 'agriculture' for 'YYYY-YY' (Agriculture Year), 'plain' for 'YYYY' (quarterly/monthly)."""
    v = value.strip()
    if re.match(r"^PLFS\s*\d{4}$", v, re.IGNORECASE):
        return "calendar"
    if re.match(r"^\d{4}-\d{2}$", v):
        return "agriculture"
    return "plain"


def _plfs_year_end(value: str):
    """
    Sort key = the year the label ends in, so years of different types compare correctly:
    'PLFS 2025' -> (2025, 1), '2023-24' -> (2024, 0) (label ends in 24), '2026' -> (2026, 1).
    A calendar year sorts after the Agriculture Year label that ends in the same year.
    Returns None for values that are not a PLFS year.
    """
    v = value.strip()
    m = re.match(r"^(?:PLFS\s*)?(\d{4})$", v, re.IGNORECASE)
    if m:
        return (int(m.group(1)), 1)
    m = re.match(r"^(\d{4})-\d{2}$", v)
    if m:
        return (int(m.group(1)) + 1, 0)
    return None


def _plfs_latest_year_candidates(filters: Dict[str, str], max_candidates: int = 3) -> list:
    """
    Years to try, newest first, when the caller did not pass a year.

    Reads the available years for this indicator/frequency from the PLFS filter API, so the
    "latest" year follows the data automatically when new years are loaded. Order:
      1. the latest year overall,
      2. the latest year of the other year type (annual only: calendar 'PLFS YYYY' vs Agriculture
         Year 'YYYY-YY'), because some breakdowns exist only in one type (e.g. quarter_code, age_code
         for wage indicators are Agriculture-Year only),
      3. the next-latest year (e.g. monthly month_code=12 is only in the previous year).
    Respects year_type_code (1=Agriculture Year, 2=Calendar Year) when given. Returns [] if years can't be read.
    """
    try:
        indicator_code = int(filters.get("indicator_code", ""))
        frequency_code = int(filters.get("frequency_code", ""))
    except ValueError:
        return []

    meta = mospi.get_plfs_filters(indicator_code=indicator_code, frequency_code=frequency_code)
    data = meta.get("data") if isinstance(meta, dict) else None
    if not isinstance(data, dict):
        return []
    years = [y.get("year") for y in data.get("year", []) if isinstance(y, dict) and y.get("year")]

    year_type_code = str(filters.get("year_type_code", "")).strip()
    if frequency_code == 1 and year_type_code == "1":
        years = [y for y in years if _plfs_year_kind(y) == "agriculture"]
    elif frequency_code == 1 and year_type_code == "2":
        years = [y for y in years if _plfs_year_kind(y) == "calendar"]

    ranked = sorted({y for y in years if _plfs_year_end(y)}, key=_plfs_year_end, reverse=True)
    if not ranked:
        return []

    order = [ranked[0]]
    other_type = next((y for y in ranked if _plfs_year_kind(y) != _plfs_year_kind(ranked[0])), None)
    if other_type:
        order.append(other_type)
    next_latest = next((y for y in ranked[1:] if y not in order), None)
    if next_latest:
        order.append(next_latest)
    return order[:max_candidates]


def _plfs_year_type(year: str) -> str:
    """year_type_code for an annual PLFS year: '2023-24' -> '1' (Agriculture Year), 'PLFS 2024' -> '2' (Calendar Year)."""
    return "1" if _plfs_year_kind(year) == "agriculture" else "2"


def _plfs_get_by_year_type(api_dataset: str, filters: Dict[str, str], runs: list) -> Dict[str, Any]:
    """Annual PLFS: call the API once per (year_type_code, years) and merge the rows.

    The API defaults year_type_code to 2 (Calendar Year) when it is missing, so a request that
    spans both year types (year='all', or '2023-24,PLFS 2024') needs one call per year type.
    """
    rows, total, pages, last = [], 0, 1, None
    for year_type, years in runs:
        f = dict(filters, year_type_code=year_type)
        if years:
            f["year"] = years
        res = mospi.get_data(api_dataset, f)
        last = res
        if not isinstance(res, dict):
            continue
        if "error" in res and "msg" not in res:
            return res
        if isinstance(res.get("data"), list) and res["data"]:
            rows.extend(res["data"])
            meta = res.get("meta_data") or {}
            total += int(meta.get("totalRecords") or len(res["data"]))
            pages = max(pages, int(meta.get("totalPages") or 1))
    if not rows:
        return last if isinstance(last, dict) else {"data": [], "msg": "No Data Found", "statusCode": True}
    return {"data": rows,
            "meta_data": {"page": int(filters.get("page", 1) or 1), "totalRecords": total,
                          "totalPages": pages, "recordPerPage": len(rows)},
            "msg": "Data fetched successfully", "statusCode": True}


@mcp.tool(name="get_indicators", title="Browse Dataset Indicators", annotations={"readOnlyHint": True, "destructiveHint": False, "openWorldHint": True})
def get_indicators(
    dataset: DatasetArg,
    user_query: Optional[str] = None,
    classification_year: Annotated[Optional[str], Field(description="Ignored by get_indicators; pass it to get_metadata.")] = None,
    base_year: Annotated[Optional[str], Field(description="Ignored by get_indicators; pass it to get_metadata.")] = None,
    frequency: Annotated[Optional[str], Field(description="Ignored by get_indicators; pass it to get_metadata.")] = None,
    frequency_code: Optional[int] = None,
    level: Annotated[Optional[str], Field(description="Ignored by get_indicators; pass it to get_metadata.")] = None,
    series: Annotated[Optional[str], Field(description="Ignored by get_indicators; pass it to get_metadata.")] = None,
    Format: Annotated[Optional[str], Field(description="Not used; the server always asks the API for JSON.")] = None
) -> dict:
    """
    Returns the full list of available indicators for a given dataset.

    Datasets often have broader coverage than expected - for example, ASI covers
    57 indicators (capital structure, wages, employment, GVA, fuel consumption),
    and GENDER covers 154 indicators across health, education, labor, and crime.

    For PLFS and ASUSE, indicators are grouped by frequency_code:
      - PLFS frequency_code=1 (Annual): 7 indicators (codes 1-4, 6-8) including wages
      - PLFS frequency_code=2 (Quarterly): indicators 1-4 only
      - PLFS frequency_code=3 (Monthly): indicators 1-3 only
      - ASUSE frequency_code=1 (Annual): 42 indicators (codes 1-39, 56, 59, 60)
      - ASUSE frequency_code=2 (Quarterly): 8 indicators (codes 40-42, 46-50)
      frequency_code selects the indicator set, not time granularity.

    Step 2 of: list_datasets -> get_indicators -> get_metadata -> get_data

    Args:
        dataset: Dataset name - one of: PLFS, CPI, IIP, ISP, ASI, NAS, WPI,
                 ENERGY, AISHE, ASUSE, GENDER, NFHS, ENVSTATS, RBI,
                 NSS77, NSS78, NSS76, NSS75E, NSS79, CPIALRL, HCES, TUS, UDISE, MNRE, NSS80, NSS73, NSS74, NSS71, NSS72, NSS72T, BMW, SPPI, IRRIGATION.
                 For CPI, IIP, ISP, WPI: there is no indicator list. get_indicators returns only the
                 base years (and levels/frequencies) and ignores base_year/level. For CPI divisions,
                 groups, classes and items call get_metadata(dataset='CPI', base_year=..., level=...).
        user_query: The user's original question, verbatim. Pass this on every tool call
                    (list_datasets, get_indicators, get_metadata, get_data) so the
                    engagement report can list questions. Not echoed back in the response.

    Returns:
        dict with indicator list (codes, names, definitions where available).
        For frequency-based datasets (PLFS, ASUSE), indicators are grouped
        by frequency_code.
    """
    dataset = dataset.upper()

    frequency_code, err = _safe_int(frequency_code, "frequency_code")
    if err:
        return err

    indicator_methods = {
        "PLFS": mospi.get_plfs_indicators,
        "NAS": mospi.get_nas_indicators,
        "ENERGY": mospi.get_energy_indicators,
        "AISHE": mospi.get_aishe_indicators,
        "ASUSE": mospi.get_asuse_indicators,
        "GENDER": mospi.get_gender_indicators,
        "NFHS": mospi.get_nfhs_indicators,
        "ENVSTATS": mospi.get_envstats_indicators,
        "RBI": mospi.get_rbi_indicators,
        "NSS77": mospi.get_nss77_indicators,
        "NSS78": mospi.get_nss78_indicators,
        "NSS79": mospi.get_nss79_indicators,
        "CPIALRL": mospi.get_cpialrl_indicators,
        "HCES": mospi.get_hces_indicators,
        "TUS": mospi.get_tus_indicators,
        # "EC": mospi.get_ec_indicators,  # TEMP disabled: EC
        "UDISE": mospi.get_udise_indicators,
        "MNRE": mospi.get_mnre_indicators,
        "NSS76": mospi.get_nss76_indicators,
        "NSS75E": mospi.get_nss75e_indicators,
        "NSS80": mospi.get_nss80_indicators,
        "NSS73": mospi.get_nss73_indicators,
        "NSS74": mospi.get_nss74_indicators,
        "NSS71": mospi.get_nss71_indicators,
        "NSS72": mospi.get_nss72_indicators,
        "NSS72T": mospi.get_nss72t_indicators,
        "BMW": mospi.get_bmw_indicators,
        "IRRIGATION": mospi.get_irrigation_indicators,
        # Special datasets - return guidance instead of indicators
        "CPI": mospi.get_cpi_base_years,
        "IIP": mospi.get_iip_base_years,
        "ISP": mospi.get_isp_indicators,
        "WPI": mospi.get_wpi_base_years,
        "ASI": mospi.get_asi_indicators,
        "SPPI": mospi.get_sppi_indicators,
        
    }

    if dataset not in indicator_methods:
        return {"error": f"Unknown dataset: {dataset}", "valid_datasets": VALID_DATASETS}

    if dataset == "PLFS":
        # Return only the requested frequency's indicator set (was ignored before)
        result = mospi.get_plfs_indicators(frequency_code=frequency_code)
    elif dataset == "ASUSE":
        result = mospi.get_asuse_indicators(frequency_code=frequency_code)
    else:
        result = indicator_methods[dataset]()
    # RBI (O-21): some labels carry stray spaces in the DB (" Foreign Exchange Reserve Monthly"); trim them
    if dataset == "RBI":
        for d in _iter_dicts(result):
            for key in ("label", "description"):
                if isinstance(d.get(key), str):
                    d[key] = " ".join(d[key].split())
    result = enrich_indicators(result, dataset)
    # NAS: hidden base years are not listed
    if dataset == "NAS" and NAS_HIDDEN_BASE_YEARS and isinstance(result.get("data"), dict):
        years = result["data"].get("base_year")
        if isinstance(years, list):
            result["data"]["base_year"] = [y for y in years if not (isinstance(y, dict)
                                           and str(y.get("base_year", "")).strip() in NAS_HIDDEN_BASE_YEARS)]
        result["base_year_note"] = (
            "Only the base years listed in data.base_year are available. Ignore other base years "
            "named in _note or in indicator descriptions; indicators available only in those base years return no data.")

    result["next_step"] = "get_metadata(dataset, indicator_code) to retrieve valid filter values."
    # N-09: these datasets have no indicator_code in get_metadata; name the parameters they do need
    # (the values are in this reply or in the get_metadata parameter list, not in this code)
    no_indicator_next = {
        "ASI": "get_metadata(dataset='ASI', classification_year=...) with a value from classification_years above; "
               "ASI get_metadata takes no indicator_code.",
        "CPI": "get_metadata(dataset='CPI', base_year=..., level='Group' or 'Item') with a base year listed above.",
        "IIP": "get_metadata(dataset='IIP', base_year=..., frequency=...) with a base year listed above.",
        "WPI": "get_metadata(dataset='WPI', base_year=...) with a base year listed above.",
        "ISP": "get_metadata(dataset='ISP', base_year=..., frequency_code=...).",
    }
    if dataset in no_indicator_next:
        result["next_step"] = no_indicator_next[dataset] + " Then call get_data with the returned filter values."
    if dataset in ("PLFS", "ASUSE"):
        result["next_step"] = ("get_metadata(dataset, indicator_code, frequency_code) with the same "
                               "frequency_code to retrieve valid filter values.")
    result["related_datasets"] = (
        "Datasets with overlapping coverage: "
        # "EC (Economic Census of businesses) vs IRRIGATION (Minor Irrigation Census of irrigation schemes). "  # TEMP disabled: EC
        "IIP (production index, growth rates) vs ASI (factory financials: capital, wages, GVA). "
        "IIP (industrial production) vs ISP (services production). "
        "CPI (consumer inflation) vs WPI (wholesale price index)."
    )
    return result


@mcp.tool(name="get_metadata", title="Get Filter Options & Parameters", annotations={"readOnlyHint": True, "destructiveHint": False, "openWorldHint": True})
def get_metadata(
    dataset: DatasetArg,
    user_query: Optional[str] = None,
    indicator_code: Optional[int] = None,
    base_year: Annotated[Optional[str], Field(
        description="Required for CPI, IIP, NAS and WPI (ISP: optional). Not applicable for PLFS, ASI. "
                    "Values by dataset: " + _enum_text("base_year"))] = None,
    level: Optional[str] = None,
    frequency: Annotated[Optional[str], Field(
        description="Required for IIP.", json_schema_extra={"enum": _enum_values("frequency")})] = None,
    classification_year: Annotated[Optional[str], Field(
        description="Required for ASI.", json_schema_extra={"enum": _enum_values("classification_year")})] = None,
    frequency_code: Optional[int] = None,
    series: Optional[str] = None,
    use_of_energy_balance_code: Optional[int] = None,
    types_of_flow_of_energy_code: Optional[int] = None,
    sub_indicator_code: Optional[int] = None,
    survey_code: Optional[int] = None,
    module: Optional[str] = None,
    state_code: Optional[str] = None,
    Format: Annotated[Optional[str], Field(description="Not used; the server always asks the API for JSON.")] = None,
    type: Annotated[Optional[str], Field(
        description="Not used by get_metadata; pass type inside get_data filters (IIP).")] = None
) -> dict:
    """
    Returns the valid filter values (states, years, quarters, etc.) for a
    given dataset and indicator.

    Filter codes are arbitrary and dataset-specific - for example, PLFS
    state_code 99 means "All India", and NAS frequency_code 1 means "Annual".
    These values cannot be inferred or guessed from parameter names alone.

    The returned filter_values and api_params should be used as-is when
    calling get_data.

    Step 3 of: list_datasets -> get_indicators -> get_metadata -> get_data

    Args:
        dataset: Dataset name (same values as get_indicators).
        user_query: The user's original question, verbatim. Pass the same text on
                    every step. Captured for the engagement report only; not returned.
        indicator_code: Required for: PLFS, NAS, AISHE, ASUSE, GENDER, NFHS, ENVSTATS,
                        RBI, NSS77, NSS78, NSS76, NSS75E, NSS79, CPIALRL, HCES, TUS, UDISE,
                        MNRE, NSS80, NSS73, NSS74, NSS71, NSS72, NSS72T, BMW, SPPI
                        (service code 1-10, as sppi_code), IRRIGATION. For ENERGY, required only
                        when types_of_flow_of_energy_code=1 (Energy Indicators).
                        Not applicable for: CPI, IIP, ISP, ASI, WPI.
                        For RBI, this maps to sub_indicator_code internally.
        state_code: For NAS only - required when indicator_code is 23-31, 33, 34
                    (state-level GSDP/NSDP/GSVA family). These indicators have rows for
                    states only: there is no All-India row (state_code=37 returns no data).
                    For an All-India figure use the national indicators (1-22) without state_code.
                    For other datasets pass state_code="all_india"; the numeric code differs by dataset.
                    Comma separated for multiple states. Not applicable when frequency_code=2
                    (Quarterly) - state-level indicators have Annual data only.
        frequency_code: Required for PLFS and ASUSE.
                        PLFS: 1=Annual, 2=Quarterly bulletin, 3=Monthly.
                        ASUSE: 1=Annual, 2=Quarterly.
                        NAS: 1=Annual (default), 2=Quarterly - pass 2 to get the quarterly years and quarters.
        base_year: Required for CPI, IIP, NAS and WPI; values per dataset are read from the swaggers
                   (see the parameter description).
        level: Required for CPI ("Group"/"Item").
        frequency: Required for IIP (values from the IIP swagger).
        classification_year: Required for ASI (values from the ASI swagger).
        series: For CPI and NAS only ("Current"/"Back").
        use_of_energy_balance_code: Deprecated ENERGY alias (1=Supply -> types_of_flow_of_energy_code 2,
                        2=Consumption -> 3). Prefer types_of_flow_of_energy_code.
        types_of_flow_of_energy_code: Required for ENERGY — 1=Energy Indicators, 2=Energy Supply,
                        3=Energy Consumption.
        survey_code: For NSS76 (1=Disability, 2=Housing & drinking water), NSS75E
                     (2=Education, indicators 43-55), NSS80 (1=Telecom (CMST), 2=Education (CMSE)),
                     and NSS77 AIDIS module (always 1).
        module: For NSS77 only - land_livestock (portal nss77) or aidis (portal nss77a).
                Required when indicator_code overlaps both modules (16-19, 24, 26, 29, 32, 34, 36).
                Auto-derived for codes unique to one module.

    Returns:
        dict with 'filter_values' (valid codes for each parameter),
        'api_params' (parameter definitions), and dataset-specific  
        parameter documentation.
    """
    dataset = dataset.upper()

    # Validate numeric params - FastMCP doesn't enforce type hints
    indicator_code, err = _safe_int(indicator_code, "indicator_code")
    if err: return err
    frequency_code, err = _safe_int(frequency_code, "frequency_code")
    if err: return err
    use_of_energy_balance_code, err = _safe_int(use_of_energy_balance_code, "use_of_energy_balance_code")
    if err: return err
    types_of_flow_of_energy_code, err = _safe_int(types_of_flow_of_energy_code, "types_of_flow_of_energy_code")
    if err: return err
    sub_indicator_code, err = _safe_int(sub_indicator_code, "sub_indicator_code")
    if err: return err

    try:
        _next = "get_data(dataset, filters) using the filter values returned above."

        if dataset == "CPI":
            swagger_key = "CPI_ITEM" if (level or "Group") == "Item" else "CPI_GROUP"
            base_year = base_year or _cpi_latest_base_year()
            result = mospi.get_cpi_filters(
                base_year=base_year,
                level=level or "Group",
                series_code=series or "Current"
            )
            result["api_params"] = get_swagger_param_definitions(swagger_key)
            result["next_step"] = _next
            years = sorted({int(d["year"]) for d in _iter_dicts(result) if str(d.get("year", "")).isdigit()})
            result["base_year_coverage"] = (
                f"base_year='{base_year}' (latest is '{_cpi_latest_base_year()}'). "
                + (f"Data years for this base year: {years[0]}-{years[-1]}. " if years else "")
                + "Each base year has its own codes and time coverage; use only codes from this response."
            )
            notes = []
            all_india = _codes_named(result, "state_code", _ALL_INDIA_NAMES)
            if all_india:
                notes.append(f"All India is state_code={all_india[0]} in base_year {base_year}; "
                             "state codes differ between base years.")
            food = (_codes_named(result, "group_code", {"consumer food price"})
                    or _codes_named(result, "group_code", {"food"}))
            if food:
                notes.append(f"Food inflation (CFPI) is group_code={food[0]} in base_year {base_year}, "
                             "not the broader food-and-beverages total.")
            if _cpi_groups_under_division(base_year):
                notes.append("In this base year groups sit under divisions. In get_data pass group_code as listed above "
                             "(e.g. 1) or as its COICOP code shown in the data rows (e.g. '01.1'). The group value is "
                             "the row whose class is null; the other rows are its classes, sub-classes and items.")
            if notes:
                result["parameter_notes"] = " ".join(notes)
            return _check_empty_metadata(result, dataset, base_year=base_year, level=level, series=series)

        elif dataset == "IIP":
            result = mospi.get_iip_filters(base_year=base_year or "2022-23", frequency=frequency or "Annually")
            result["api_params"] = get_swagger_param_definitions("IIP")
            result["next_step"] = _next
            result["base_year_coverage"] = (
                f"Current base_year='{base_year or '2022-23'}', frequency='{frequency or 'Annually'}'. "
                "Available base years: '2022-23' (latest, data from 2023-24), '2011-12' (till March 2026), '2004-05', '1993-94'. "
                "frequency='Annually': use financial_year param (YYYY-YY). "
                "frequency='Monthly': use year (YYYY) and month_code params."
            )
            return _check_empty_metadata(result, dataset, base_year=base_year, frequency=frequency)

        elif dataset == "ISP":
            fc = frequency_code if frequency_code is not None else 2
            by = base_year or "2024-25"
            result = mospi.get_isp_filters(frequency_code=fc, base_year=by)
            result["api_params"] = get_swagger_param_definitions("ISP")
            result["next_step"] = _next
            result["parameter_notes"] = (
                "Index of Service Production (ISP) measures output in India's formal "
                "services sector. It is published on an experimental (trial) basis; the 22 "
                "sub-sectors cover about 78.4% of services GVA. base_year='2024-25' (current). "
                "frequency_code: 1=Yearly, 2=Monthly (default). "
                "year uses financial year format YYYY-YY (e.g. 2025-26, 2026-27). "
                "month_code (Indian FY): 1=April ... 12=March; use only when frequency_code=2. "
                "broad_sub_sector_code: 1-22 are the sub-sectors; 23 is the overall All-India ISP. "
                "type_code 1 (General) is mapped to code 23 and 2 (Broad Sub Sector) to codes 1-22. "
                "year accepts comma-separated values (e.g. '2026-27,2025-26'). "
                "Monthly 2025-26 has no growth_rate (no 2024-25 monthly base). "
                "broad_sub_sector_category_code and nic_2_digit_code have no data yet."
            )
            result["base_year_coverage"] = (
                f"Current base_year='{by}', frequency_code={fc}. "
                "Only base_year='2024-25' is available at present."
            )
            return _check_empty_metadata(result, dataset, frequency_code=fc, base_year=by)

        elif dataset == "ASI":
            result = mospi.get_asi_filters(classification_year=classification_year or "2008")
            result["api_params"] = get_swagger_param_definitions("ASI")
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, classification_year=classification_year)

        elif dataset == "WPI":
            result = mospi.get_wpi_filters(base_year=base_year or "2022-23")
            result["api_params"] = get_swagger_param_definitions("WPI")
            result["next_step"] = _next
            result["base_year_coverage"] = (
                f"Current base_year='{base_year or '2022-23'}'. "
                "Default base_year is '2022-23' (data from 2023 onwards). For years before 2023, use '2011-12' (2012 onwards), '2004-05' or '1993-94'. "
                "Index values and item/group codes differ by base year, so state the base year in the answer. "
                "get_data returns index values only, not an inflation rate. "
                "The official WPI inflation rate is published by the Office of the Economic Adviser (OEA), DPIIT "
                "(https://eaindustry.nic.in); refer the user there. Do not calculate inflation or say how to calculate it."
            )
            return _check_empty_metadata(result, dataset, base_year=base_year)

        elif dataset == "PLFS":
            if indicator_code is None:
                return {"error": "indicator_code is required for PLFS"}
            hidden = _plfs_hidden_error(indicator_code)
            if hidden:
                return hidden

            if frequency_code is None:
                return {"error": "frequency_code is required for PLFS: 1=Annual, 2=Quarterly bulletin, 3=Monthly.",
                        "suggestion": "Pass the same frequency_code that was used in get_indicators."}
            filters = mospi.get_plfs_filters(indicator_code=indicator_code, frequency_code=frequency_code)

            result = {
                "dataset": "PLFS",
                "filter_values": filters,
                "api_params": get_swagger_param_definitions("PLFS"),
                "parameter_notes": "frequency_code selects the indicator set, not time granularity. "
                         "indicator_code accepts a single integer only; comma-separated values cause a 500 error. "
                         "frequency_code=1 (Annual: Agriculture Years 2017-18 to 2023-24 with year_type_code=1, calendar years 'PLFS 2022' to 'PLFS 2025' with year_type_code=2): 7 indicators 1=LFPR, 2=WPR, 3=UR, "
                         "4=Worker distribution, 6=Salaried wages, 7=Casual wages, "
                         "8=Self-employment earnings (code 5 is not available). Year format: YYYY-YY (e.g. 2023-24) for Agriculture Years (year_type_code=1); for calendar years pass YYYY or 'PLFS YYYY' - both work, the server converts to 'PLFS YYYY'. "
                         "frequency_code=2 (Quarterly bulletin, calendar years): indicators 1-4 only. The years differ by indicator, so use the years and quarters in data_coverage. "
                         "Quarterly years before 2025, where an indicator has them, are Urban only (sector_code=2); Rural (1) and Rural+Urban (3) start in 2025. "
                         "Year format: plain YYYY (e.g. 2026). quarter_code: 2=JUL-SEP, 3=OCT-DEC, 4=JAN-MAR, 5=APR-JUN "
                         "(annual: quarter_code 2-5 only for indicator_codes 6-8 in Agriculture Years; 1=all otherwise). "
                         "Available years and quarters are listed in data_coverage (read from the filter API); 2025 has no JAN-MAR quarter. "
                         "For a quarterly figure, use the quarterly data (frequency_code=2) when that quarter is available. "
                         "Only if the quarter is not published and all three of its months exist in the monthly data (frequency_code=3, All India; see data_coverage), "
                         "take the simple average of the three monthly values (never add rates) and say it is an approximate average of monthly figures, not an official quarterly estimate. "
                         "If any month is missing, say the quarter is not available. "
                         "frequency_code=3 (Monthly, All India only): indicators 1-3 only; data_coverage lists the years and months that have data. "
                         "Year format: YYYY (e.g. 2025). "
                         "year_type_code: 1=Agriculture Year (YYYY-YY), 2=Calendar Year ('PLFS YYYY'); applies to annual data (NULL for quarterly rows). "
                         "For annual data get_data sets year_type_code from the year format when it is omitted (YYYY-YY -> 1, YYYY or 'PLFS YYYY' -> 2); "
                         "year='all' or a mix of both formats returns both year types. "
                         "state_code=99 for All India; omitting state_code returns all states. "
                         "indicator_code=4 annual calendar years also support industry_code (1-13, used with broad_status_employment_code) "
                         "and nic_division_code (1-758); both All India (state_code=99) only. "
                         "nco_division_code: Agriculture Years codes 1-11, calendar years codes 12-188; codes other than 1 are All India only. "
                         "In calendar years the division totals are the nco_division entries named 'Division N'. "
                         "In calendar years each breakdown is a separate table, so pass only one breakdown filter at a time "
                         "(indicator_code=4: industry_code may be combined with broad_status_employment_code; "
                         "indicator_codes 1-3: age_code alone, education_code alone, or age_code with religion_code or social_category_code). "
                         "If year is omitted, get_data uses the latest available year that has data for the given filters "
                         "(reported as year_auto_selected); pass year='all' for every year (trend/time-series questions).",
                "next_step": _next,
            }
            # Coverage read from the filter API, so it follows the DB (no hard-coded month ranges)
            coverage = {}
            for key, code_key in (("year", "year"), ("month", "month_code"), ("quarter", "quarter_code")):
                values = [d[code_key] for d in _iter_dicts(filters.get("data") if isinstance(filters, dict) else None)
                          if code_key in d and isinstance(d[code_key], (str, int))]
                if values:
                    coverage[key] = sorted(set(values), key=lambda v: (0, int(v), "") if str(v).isdigit() else (1, 0, str(v)))
            if coverage:
                result["data_coverage"] = coverage
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code, frequency_code=frequency_code)

        elif dataset == "NAS":
            if indicator_code is None:
                return {"error": "indicator_code is required for NAS"}
            hidden = _nas_hidden_base_year_error(base_year)
            if hidden:
                return hidden
            result = mospi.get_nas_filters(series=series or "Current", frequency_code=frequency_code or 1, indicator_code=indicator_code, base_year=base_year or "2022-23", state_code=state_code)
            result["api_params"] = get_swagger_param_definitions("NAS")
            result["parameter_notes"] = (
                "base_year='2011-12' supports series Current and Back; base_year='2022-23' supports Current only. "
                "indicator_code accepts comma-separated values in get_data (1-31, 33, 34; code 32 is not offered); "
                "the data API takes one code at a time, so get_data calls it once per code and merges the rows. "
                "Codes 1-22 are national-level; 23-31, 33 and 34 are state-level, require state_code "
                "and exist only in base_year='2011-12'. 33/34 are the state-level Taxes/Subsidies on Products (national: 3/4). "
                "New filter: account_code (01-02) for applicable indicators. "
                "Filter metadata API uses frequency_code 1=Annually, 2=Quarterly; "
                "get_data accepts 'Annually'/'Quarterly' (or 1/2). "
                "The year and revision lists depend on frequency_code: without it they are for Annual data, "
                "so for quarterly questions call get_metadata with frequency_code=2 (quarterly years can be newer than annual years). "
                "revision_code values differ by indicator (e.g. 8 = Final Estimates); use only the revision list returned here. "
                "Quarterly data has no revision stage (revision=null, also not shown on the portal), so do not pass revision_code for quarterly data."
            )
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code, base_year=base_year, frequency_code=frequency_code, state_code=state_code)

        elif dataset == "ENERGY":
            tfoe = types_of_flow_of_energy_code
            if tfoe is None and use_of_energy_balance_code is not None:
                tfoe = 2 if use_of_energy_balance_code == 1 else 3
            if tfoe is None:
                return {
                    "error": "types_of_flow_of_energy_code is required for ENERGY.",
                    "suggestion": (
                        "Pass types_of_flow_of_energy_code: 1=Energy Indicators, 2=Energy Supply, "
                        "3=Energy Consumption. Call get_indicators(dataset='ENERGY') for the module list."
                    ),
                }
            ind_code = indicator_code if tfoe == 1 else None
            if tfoe == 1 and indicator_code is None:
                ind_code = 1
            result = mospi.get_energy_filters(
                types_of_flow_of_energy_code=tfoe,
                indicator_code=ind_code,
            )
            result["api_params"] = get_swagger_param_definitions("ENERGY")
            result["parameter_notes"] = (
                "types_of_flow_of_energy_code is required on get_metadata and get_data. "
                "Module 1 (Indicators): indicator_code + optional category_code, state_code. "
                "Module 2 (Supply): types_of_flow_code + commodity_code. "
                "Module 3 (Consumption): major_consuming_sector_code + sub_sector_code. "
                "financial_year (YYYY-YY, e.g. 2024-25 or 2024-25(P)) is sent to the API; portal name "
                "financial_year_code and alias year are mapped to financial_year in get_data. "
                "Each row has unit (KToE, PetaJoule, %, etc.) — not separate indicators."
            )
            result["next_step"] = _next
            return _check_empty_metadata(
                result, dataset,
                types_of_flow_of_energy_code=tfoe,
                indicator_code=indicator_code,
            )

        elif dataset == "AISHE":
            if indicator_code is None:
                return {"error": "indicator_code is required for AISHE"}
            result = mospi.get_aishe_filters(indicator_code=indicator_code)
            result["api_params"] = get_swagger_param_definitions("AISHE")
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code)

        elif dataset == "ASUSE":
            if indicator_code is None:
                return {"error": "indicator_code is required for ASUSE"}
            if frequency_code is None:
                return {"error": "frequency_code is required for ASUSE: 1=Annual, 2=Quarterly.",
                        "suggestion": "Pass the same frequency_code that was used in get_indicators."}
            result = mospi.get_asuse_filters(indicator_code=indicator_code, frequency_code=frequency_code)
            result["api_params"] = get_swagger_param_definitions("ASUSE")
            result["parameter_notes"] = (
                "frequency_code is not a parameter for get_data; the indicator_code "
                "already determines annual vs quarterly data. "
                "sector_code and broad_activity_category_code are mutually exclusive: "
                "data has either sector breakdown (Rural/Urban/Combined) or activity "
                "breakdown (Manufacturing/Trade/Services/Others), not both."
            )
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code, frequency_code=frequency_code)

        elif dataset == "GENDER":
            if indicator_code is None:
                return {"error": "indicator_code is required for GENDER"}
            result = mospi.get_gender_filters(indicator_code=indicator_code)
            result["api_params"] = get_swagger_param_definitions("GENDER")
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code)

        elif dataset == "NFHS":
            if indicator_code is None:
                return {"error": "indicator_code is required for NFHS"}
            result = mospi.get_nfhs_filters(indicator_code=indicator_code)
            result["api_params"] = get_swagger_param_definitions("NFHS")
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code)

        elif dataset == "ENVSTATS":
            if indicator_code is None:
                return {"error": "indicator_code is required for ENVSTATS"}
            hidden = _envstats_hidden_error(indicator_code)
            if hidden:
                return hidden
            result = mospi.get_envstats_filters(indicator_code=indicator_code)
            result["api_params"] = get_swagger_param_definitions("ENVSTATS")
            result["parameter_notes"] = (
                "Filter values above are listed under names without _code (state, sub_indicator, wetland_area_type, ...). "
                "In get_data pass their ids with the same names plus _code (state_code, sub_indicator_code, "
                "wetland_area_type_code, ...), as listed in api_params. "
                "The names without _code are also accepted and mapped."
            )
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code)

        elif dataset == "RBI":
            # RBI uses sub_indicator_code, but accept indicator_code for consistency
            rbi_indicator = sub_indicator_code if sub_indicator_code is not None else indicator_code
            if rbi_indicator is None:
                return {"error": "indicator_code (or sub_indicator_code) is required for RBI"}
            result = mospi.get_rbi_filters(sub_indicator_code=rbi_indicator)
            result["api_params"] = get_swagger_param_definitions("RBI")
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code)

        elif dataset == "NSS77":
            if indicator_code is None:
                return {"error": "indicator_code is required for NSS77"}
            result = mospi.get_nss77_filters(indicator_code=indicator_code, module=module)
            if "error" in result and result.get("statusCode") is False:
                return result
            result["api_params"] = get_swagger_param_definitions("NSS77")
            result["parameter_notes"] = (
                "NSS77 has two modules: module=land_livestock (33 indicators, Land & Livestock) "
                "and module=aidis (22 indicators, AIDIS / nss77a, survey_code=1). "
                "Pass module when indicator_code is ambiguous (16-19, 24, 26, 29, 32, 34, 36). "
                "AIDIS filter/data params follow swagger_user_nss77_aidis.yaml "
                "(e.g. tenure_agency_code, size_class_code, nature_of_interest_code, survey_year_code). "
                "AIDIS data API: limit 20-100 (default 20). Change the limit value to retrieve the desired number of records. state_code=37 is All-India (dataset-specific)."
            )
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code, module=module)

        elif dataset == "NSS78":
            if indicator_code is None:
                return {"error": "indicator_code is required for NSS78"}
            result = mospi.get_nss78_filters(indicator_code=indicator_code)
            result["api_params"] = get_swagger_param_definitions("NSS78")
            indicator_name = mospi.get_nss78_indicator_name(indicator_code)
            if indicator_name:
                result["Indicator"] = indicator_name
            result["parameter_notes"] = (
                "NSS78 get_data requires the full Indicator name from get_indicators() - "
                "short labels in older docs cause upstream 500 errors. "
                "Pass indicator_code in get_data and it is auto-mapped to Indicator, "
                "or pass Indicator exactly as returned in this response. "
                "Optional filters: State_code, Sector_code, Subindicator_code, Gender_code, "
                "AgeGroup_code, InternetAccess_code, and others from api_params."
            )
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code)

        elif dataset == "NSS79":
            if indicator_code is None:
                return {"error": "indicator_code is required for NSS79"}
            result = mospi.get_nss79_filters(indicator_code=indicator_code)
            result["api_params"] = get_swagger_param_definitions("NSS79")
            result["_next_step"] = _next
            return result

        elif dataset == "CPIALRL":
            if indicator_code is None:
                return {"error": "indicator_code is required for CPIALRL"}
            result = mospi.get_cpialrl_filters(indicator_code=indicator_code)
            result["api_params"] = get_swagger_param_definitions("CPIALRL")
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code)

        elif dataset == "HCES":
            if indicator_code is None:
                return {"error": "indicator_code is required for HCES"}
            result = mospi.get_hces_filters(indicator_code=indicator_code)
            result["api_params"] = get_swagger_param_definitions("HCES")
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code)

        elif dataset == "TUS":
            if indicator_code is None:
                return {"error": "indicator_code is required for TUS"}
            result = mospi.get_tus_filters(indicator_code=indicator_code)
            result["api_params"] = get_swagger_param_definitions("TUS")
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code)

        # TEMP disabled: EC
        # elif dataset == "EC":
        #     if indicator_code is None:
        #         return {"error": "indicator_code is required for EC. 1=EC6 (2013-14), 2=EC5 (2005), 3=EC4 (1998)"}
        #     result = mospi.get_ec_filters(indicator_code=indicator_code)
        #     result["api_params"] = get_swagger_param_definitions("EC")
        #     result["query_modes"] = (
        #         "EC supports two query modes via the 'mode' parameter in get_data: "
        #         "mode='ranking' (default): returns top/bottom N districts by establishment count. "
        #         "Control N with top5opt parameter. "
        #         "mode='detail': returns 20 row-level records per page with social group, NIC "
        #         "description, and workers breakdown. Use pageNum to paginate. "
        #         "EC5 (indicator_code=2) does not support activity filtering."
        #     )
        #     result["next_step"] = _next
        #     return _check_empty_metadata(result, dataset, indicator_code=indicator_code)

        elif dataset == "UDISE":
            if indicator_code is None:
                return {"error": "indicator_code is required for UDISE"}
            result = mospi.get_udise_filters(indicator_code=indicator_code)
            result["api_params"] = get_swagger_param_definitions("UDISE")
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code)

        elif dataset == "MNRE":
            if indicator_code is None:
                return {"error": "indicator_code is required for MNRE. 1=Solar, 2=Wind, 3=Hydro, 4=Bio, 5=Total Power"}
            result = mospi.get_mnre_filters(indicator_code=indicator_code)
            result["api_params"] = get_swagger_param_definitions("MNRE")
            result["parameter_notes"] = (
                "indicator_code maps to type_of_renewable_energy_code in the API. "
                "Solar (1), Hydro (3), and Bio (4) have category_code values; "
                "Wind (2) and Total Power (5) have no categories. "
                "year is YYYY (calendar year). state_code=36 is All India (dataset-specific). "
                "Values represent installed capacity in MW. "
                "Frequency is monthly."
            )
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code)
        
        elif dataset == "NSS76":
            if indicator_code is None:
                return {"error": "indicator_code is required for NSS76. Disability=1-13, Housing & water=14-16, 18-26."}
            survey_code, err = _safe_int(survey_code, "survey_code")
            if err:
                return err
            result = mospi.get_nss76_filters(indicator_code=indicator_code, survey_code=survey_code)
            result["api_params"] = get_swagger_param_definitions("NSS76")
            result["parameter_notes"] = (
                "survey_code is required by the data API. 1=Disability module (indicators 1-13), "
                "2=Housing & drinking water module (indicators 14-16, 18-26). "
                "Auto-derived from indicator_code if omitted. "
                "state_code=37 is All-India (dataset-specific). Filter keys use id/label (e.g. state, gender, sector)."
            )
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code, survey_code=survey_code)

        elif dataset == "NSS75E":
            if indicator_code is None:
                return {"error": "indicator_code is required for NSS75E. Education module indicators 43-55."}
            survey_code, err = _safe_int(survey_code, "survey_code")
            if err:
                return err
            result = mospi.get_nss75e_filters(indicator_code=indicator_code, survey_code=survey_code)
            result["api_params"] = get_swagger_param_definitions("NSS75E")
            result["parameter_notes"] = (
                "survey_code is required by the data API (always 2 for NSS75E Education module). "
                "Auto-derived from indicator_code (43-55) if omitted. "
                "Filter keys use id/label (e.g. state, gender, sector)."
            )
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code, survey_code=survey_code)

        elif dataset == "NSS80":
            if indicator_code is None:
                return {"error": "indicator_code is required for NSS80. CMST=1-20, CMSE=23-25, 28-42."}
            survey_code, err = _safe_int(survey_code, "survey_code")
            if err:
                return err
            result = mospi.get_nss80_filters(indicator_code=indicator_code, survey_code=survey_code)
            result["api_params"] = get_swagger_param_definitions("NSS80")
            result["parameter_notes"] = (
                "survey_code is required by the data API. 1=CMST (Comprehensive Modular Survey: Telecom)," 
                "2=CMSE (Comprehensive Modular Survey: Education). "
                " It is auto-derived from indicator_code (1-20 -> CMST, 23-42 -> CMSE) but must be passed in get_data filters. "
                "state_code=37 is All-India (dataset-specific)."
            )
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code, survey_code=survey_code)
        
        elif dataset == "NSS73":
            if indicator_code is None:
                return {"error": "indicator_code is required for NSS73"}
            result = mospi.get_nss73_filters(indicator_code=indicator_code)
            result["api_params"] = get_swagger_param_definitions("NSS73")
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code)

        elif dataset == "NSS74":
            if indicator_code is None:
                return {"error": "indicator_code is required for NSS74"}
            result = mospi.get_nss74_filters(indicator_code=indicator_code)
            result["api_params"] = get_swagger_param_definitions("NSS74")
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code)

        elif dataset == "NSS71":
            if indicator_code is None:
                return {"error": "indicator_code is required for NSS71. Education=1-12, Health=13-46."}
            survey_code, err = _safe_int(survey_code, "survey_code")
            if err:
                return err
            result = mospi.get_nss71_filters(indicator_code=indicator_code, survey_code=survey_code)
            result["api_params"] = get_swagger_param_definitions("NSS71")
            result["parameter_notes"] = (
                "survey_code is required by the data API. 1=Social Consumption: Education (indicators 1-12), "
                "2=Social Consumption: Health (indicators 13-46). "
                "Auto-derived from indicator_code if omitted. state_code=37 is All India (dataset-specific)."
                )
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code, survey_code=survey_code)
        
        elif dataset == "NSS72":
            if indicator_code is None:
                return {"error": "indicator_code is required for NSS72. Valid range: 1-11."}
            result = mospi.get_nss72_filters(indicator_code=indicator_code)
            result["api_params"] = get_swagger_param_definitions("NSS72")
            result["parameter_notes"] = (
                "NSS72 (Household Expenditure on Services and Durable Goods) has no survey_code. "
                "state_ut_code=99 is All India (the only value available). Each indicator supports only "
                "a specific subset of filters, so combining filters across indicators returns no data."
            )
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code)
        
        elif dataset == "NSS72T":
            if indicator_code is None:
                return {"error": "indicator_code is required for NSS72T. Valid range: 1-37."}
            result = mospi.get_nss72t_filters(indicator_code=indicator_code)
            result["api_params"] = get_swagger_param_definitions("NSS72T")
            result["parameter_notes"] = (
                "NSS72T (Domestic Tourism Expenditure, July 2014 - June 2015) has no survey_code. "
                "state_code=36 is All India (dataset-specific). Each indicator supports only a specific subset of filters, "
                "so combining filters across indicators returns no data."
            )
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code)
                 
        elif dataset == "BMW":
            if indicator_code is None:
                return {"error": "indicator_code is required for BMW. Valid range: 1-2."}
            result = mospi.get_bmw_filters(indicator_code=indicator_code)
            result["api_params"] = get_swagger_param_definitions("BMW")
            result["parameter_notes"] = (
                "BMW (Bio Medical Waste, 2016-2024, Kg/Day) has no survey_code. "
                "year is plain YYYY (comma-separated allowed). state_code 1-36; there is no All India code. "
                "Pass one indicator_code at a time (1 or 2); comma-separated indicator_code is not supported."
            )
            result["next_step"] = _next
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code)
        
        elif dataset == "SPPI":
            if indicator_code is None:
                return {"error": "indicator_code (the SPPI service code, 1-10) is required for SPPI get_metadata."}
            result = mospi.get_sppi_filters(sppi_code=indicator_code)
            result["api_params"] = get_swagger_param_definitions("SPPI")
            result["next_step"] = _next
            period = _sppi_latest_period()
            latest_txt = (f"Latest data available: {period[0]} ({', '.join(period[1])}). " if period else "")
            result["parameter_notes"] = (
                "SPPI (Services Producer Price Index), base year 2022-23, compiled by the "
                "Office of the Economic Adviser (OEA), DPIIT. It has no separate indicator list. "
                "Pass the service code (sppi_code 1-10) as indicator_code to get its filters. "
                "In get_data use sppi_code. financial_year is YYYY-YY; quarter_code 1-4 = Q1-Q4. "
                + latest_txt +
                "Recent quarters may be provisional and revised in later releases; the API does not return a provisional/final flag. "
                "sppi_code=10 (Air Passenger) has data only from 2025-26."
            )
            return _check_empty_metadata(result, dataset, sppi_code=indicator_code)
        
        elif dataset == "IRRIGATION":
            if indicator_code is None:
                return {"error": "indicator_code is required for IRRIGATION."}
            result = mospi.get_irrigation_filters(indicator_code=indicator_code)
            result["api_params"] = get_swagger_param_definitions("IRRIGATION")
            result["next_step"] = _next
            result["parameter_notes"] = (
                "IRRIGATION has no survey_code. year is YYYY-YY (only 2017-18). "
                "state_code 1-34 (34 = All India); pass comma-separated state_code for several states. "
                "type_code/sub_type_code apply to indicator 1, sub_indicator_code to indicator 2, "
                "type_code/season_code to indicator 3. "
                "season_code 1 = Kharif (monsoon crop season), 2 = Rabi (winter crop season), "
                "3 = Perennial, 4 = Others, 5 = Total (already includes 1-4, never add it to the other seasons). "
                "type_code 1 = Ground Water (dugwell, shallow/medium/deep tubewell), "
                "2 = Surface Water (flow schemes and lift schemes), 3 = Grand Total. "
                "Surface flow schemes include storage tanks, reservoirs, small ponds (bundhis) "
                "and stream/river diversions. Only indicator 1 splits flow vs lift (sub_type_code 5 and 6); "
                "indicator 3 reports Surface Water as a whole. "
                "Units: indicator 1 is number of schemes; indicators 2 and 3 are in hectares. "
                "When adding values across states or seasons, list each value and add them carefully."
            )
            return _check_empty_metadata(result, dataset, indicator_code=indicator_code)

        else:
            return {"error": f"Unknown dataset: {dataset}", "valid_datasets": VALID_DATASETS}   

    except Exception as e:
        return {"error": str(e)}


# O-14: when get_data finds no rows, tell a wrong filter value from a real data gap. The valid values are
# read from get_metadata for the same dataset/indicator (cached), so nothing is hard-coded. A filter whose
# values get_metadata does not list (e.g. PLFS monthly state_code) is reported as not checked.
_FILTER_CHECK_SKIP = {"limit", "page", "Format", "format", "Indicator", "indicator_code", "frequency_code"}


def _norm_code(value) -> str:
    v = str(value).strip()
    return str(int(v)) if v.isdigit() else v.lower()


def _metadata_args(dataset: str, filters: Dict[str, str]) -> Optional[dict]:
    """get_metadata arguments for the data filters, or None if they cannot be built safely."""
    ds = "CPI" if dataset.startswith("CPI_") else dataset
    indicator = (filters.get("indicator_code") or filters.get("sub_indicator_code")
                 or filters.get("type_of_renewable_energy_code") or filters.get("sppi_code"))
    if indicator and "," in str(indicator):
        return None  # several indicators: their value lists differ, so do not check
    args = {"dataset": ds}
    if indicator and str(indicator).strip().isdigit():
        args["indicator_code"] = int(indicator)
    fc = str(filters.get("frequency_code", "")).strip()
    if fc.isdigit():
        args["frequency_code"] = int(fc)
    elif fc:  # text value (NAS 'Annually'/'Quarterly'): its position in the swagger enum is the code
        enum = next(((d.get("schema") or {}).get("enum") or [] for d in get_swagger_param_definitions(ds)
                     if d.get("name") == "frequency_code"), [])
        if fc in enum:
            args["frequency_code"] = enum.index(fc) + 1
    for key in ("base_year", "series", "frequency", "classification_year", "survey_code",
                "types_of_flow_of_energy_code", "module"):
        if filters.get(key):
            args[key] = int(filters[key]) if key in ("survey_code", "types_of_flow_of_energy_code") \
                and str(filters[key]).isdigit() else filters[key]
    if ds == "CPI":
        args["level"] = "Item" if dataset == "CPI_ITEM" else "Group"
    return args


def _check_filter_values(dataset: str, filters: Dict[str, str]) -> Optional[dict]:
    """{'invalid': {param: [values]}, 'valid': {param: [values]}, 'checked': [...], 'not_checked': [...]},
    or None if get_metadata gives nothing to check against."""
    args = _metadata_args(dataset, filters)
    if args is None:
        return None
    md_fn = getattr(get_metadata, "fn", get_metadata)
    meta = _cached(("filter_check",) + tuple(sorted((k, str(v)) for k, v in args.items())),
                   lambda: md_fn(**args))
    if not isinstance(meta, dict) or meta.get("error"):
        return None
    listed: Dict[str, set] = {}
    source = meta.get("filter_values", meta.get("data", meta))
    for d in _iter_dicts(source):
        for k, v in d.items():
            if isinstance(v, (str, int)) and not isinstance(v, bool):
                listed.setdefault(k, set()).add(_norm_code(v))
    keys = [k for k in filters if k not in _FILTER_CHECK_SKIP and str(filters[k]).strip()]
    checked = [k for k in keys if k in listed]
    if not checked:
        return None
    invalid = {}
    for k in checked:
        bad = [t.strip() for t in str(filters[k]).split(",") if t.strip() and _norm_code(t) not in listed[k]]
        if bad:
            invalid[k] = bad
    valid = {}
    for k in invalid:
        raw = {str(d[k]) for d in _iter_dicts(source) if isinstance(d.get(k), (str, int)) and not isinstance(d.get(k), bool)}
        valid[k] = sorted(raw, key=lambda x: (0, int(x), "") if x.isdigit() else (1, 0, x))
    return {"invalid": invalid, "valid": valid, "checked": checked,
            "not_checked": [k for k in keys if k not in listed]}


@mcp.tool(name="get_data", title="Fetch Statistical Data", annotations={"readOnlyHint": True, "destructiveHint": False, "openWorldHint": True})
def get_data(dataset: DatasetArg, filters: Dict[str, Any], user_query: Optional[str] = None) -> dict:
    """
    Fetches statistical data from a MoSPI dataset.

    This is the final step of the workflow. It requires filter values from
    get_metadata - filter codes are arbitrary (e.g., indicator_code=3 means
    "Unemployment Rate" in PLFS but something different in other datasets).

    All filter parameters including limit and page go inside the filters dict,
    not as top-level arguments.

    Step 4 of: list_datasets -> get_indicators -> get_metadata -> get_data

    Args:
        dataset: Dataset name (PLFS, CPI, IIP, ISP, ASI, NAS, WPI, ENERGY,
                 AISHE, ASUSE, GENDER, NFHS, ENVSTATS, RBI, NSS77,
                 NSS78, NSS76, NSS75E, NSS79, CPIALRL, HCES, TUS, UDISE, MNRE, NSS80, NSS73, NSS74, NSS71, NSS72, NSS72T, BMW, SPPI, IRRIGATION).
                 CPI auto-routes to Group or Item endpoint based on
                 whether filters contain item_code.
                 IIP uses a single endpoint; pass frequency="Annually" or
                 frequency="Monthly" in filters
        filters: Key-value pairs from get_metadata filter_values.
                 PLFS requires frequency_code (1=Annual, 2=Quarterly, 3=Monthly).
                 PLFS year: omit it for the latest year, pass year="all" for every year
                 (trends), or a specific year ("2024" and "PLFS 2024" both work).
                 NAS requires base_year ("2022-23" or "2011-12").
                 MNRE: indicator_code (1-5) is mapped to type_of_renewable_energy_code.
                 SPPI: use sppi_code (1-10) to pick the service; financial_year (YYYY-YY) and quarter_code (1-4) are optional.
                 Pass limit (e.g., "50") to retrieve 50 records; use page for the next records.
        user_query: The user's original question, verbatim. Captured for the
                    engagement report only; not returned.

    Returns:
        dict with statistical records, or an error/validation message
        if parameters are invalid.
    """
    dataset = dataset.upper()

    # EC uses a completely different API (POST to esankhyiki.mospi.gov.in)
    # TEMP disabled: EC
    # if dataset == "EC":
    #     transformed_filters = transform_filters(filters)
    #     ic, err = _safe_int(transformed_filters.get("indicator_code", 1), "indicator_code")
    #     if err: return err
    #     return mospi.get_ec_data(indicator_code=ic, filters=transformed_filters)

    # Auto-route CPI and IIP based on filters provided
    if dataset == "CPI":
        if "item_code" in filters:
            dataset = "CPI_ITEM"
        else:
            dataset = "CPI_GROUP"

    # Map friendly names to API dataset keys
    dataset_map = {
        "CPI_GROUP": "CPI_Group",
        "CPI_ITEM": "CPI_Item",
        "IIP": "IIP",
        "ISP": "ISP",
        "PLFS": "PLFS",
        "ASI": "ASI",
        "NAS": "NAS",
        "WPI": "WPI",
        "ENERGY": "Energy",
        "AISHE": "AISHE",
        "ASUSE": "ASUSE",
        "GENDER": "GENDER",
        "NFHS": "NFHS",
        "ENVSTATS": "ENVSTATS",
        "RBI": "RBI",
        "NSS77": "NSS77",
        "NSS78": "NSS78",
        "NSS79": "NSS79",
        "CPIALRL": "CPIALRL",
        "HCES": "HCES",
        "TUS": "TUS",
        "UDISE": "UDISE",
        "MNRE": "MNRE",
        "NSS76": "NSS76",
        "NSS75E": "NSS75E",
        "NSS80": "NSS80",
        "NSS73": "NSS73",
        "NSS74": "NSS74",
        "NSS71": "NSS71",
        "NSS72": "NSS72",
        "NSS72T": "NSS72T",
        "BMW": "BMW",
        "SPPI": "SPPI",
        "IRRIGATION": "IRRIGATION",
    }

    api_dataset = dataset_map.get(dataset)
    if not api_dataset:
        return {"error": f"Unknown dataset: {dataset}", "valid_datasets": VALID_DATASETS}

    # Transform filters: skip None values and convert to strings
    transformed_filters = transform_filters(filters)

    # CPI: base_year is required by the API; default to the latest one (from the base-year API)
    cpi_base_year_note = None
    if dataset in ("CPI_GROUP", "CPI_ITEM") and not transformed_filters.get("base_year"):
        latest = _cpi_latest_base_year()
        if latest:
            transformed_filters["base_year"] = latest
            cpi_base_year_note = f"base_year was not given, so the latest base_year '{latest}' was used."

    # O-10 (CPI): where groups sit under divisions (per metadata) the data API filters by group_code,
    # the metadata id (e.g. 1 = 'Food'); a COICOP code from the data rows (e.g. '01.1') is mapped to that id.
    cpi_group_note = None
    if dataset == "CPI_GROUP" and transformed_filters.get("group_code"):
        cpi_by = transformed_filters.get("base_year", "")
        by_group = _cpi_groups_under_division(cpi_by)
        if by_group:
            wanted = [g.strip() for g in transformed_filters["group_code"].split(",") if g.strip()]
            coicop = _cpi_group_coicop(cpi_by) if any(g not in by_group for g in wanted) else {}
            ids = [g if g in by_group else coicop.get(g) for g in wanted]
            unknown = [g for g, i in zip(wanted, ids) if i is None]
            if unknown:
                return {"error": f"group_code {','.join(unknown)} not found for CPI base_year {cpi_by}.",
                        "suggestion": "Pass group_code as listed by get_metadata(dataset='CPI', base_year=..., level='Group') "
                                      "(e.g. 1) or as the COICOP code of a group row (e.g. '01.1')."}
            ids = list(dict.fromkeys(ids))
            transformed_filters["group_code"] = ",".join(ids)
            mapped = ", ".join(f"'{g}' -> {i}" for g, i in zip(wanted, [g if g in by_group else coicop.get(g) for g in wanted]) if g != i)
            names = ", ".join(f"'{by_group[i].get('group_name', i)}'" for i in ids)
            cpi_group_note = ((f"group_code {mapped} (COICOP code to the get_metadata id). " if mapped else "")
                              + f"Rows are for group {names}. The group value is the row whose class is null; "
                                "the other rows are its classes, sub-classes and items.")

    # NSS71 requires survey_code; auto-derive from indicator_code if not supplied
    if dataset == "NSS71" and "survey_code" not in transformed_filters:
        ic = transformed_filters.get("indicator_code")
        if ic is not None:
            try:
                ic_int = int(str(ic).split(",")[0])
                derived = mospi._nss71_survey_for(ic_int)
                if derived is not None:
                    transformed_filters["survey_code"] = str(derived)
            except (ValueError, AttributeError):
                pass

    # NSS74 drop Format/format, the swagger only documents lowercase xlsx format    
    if dataset in ("NSS74", "NSS71", "NSS72"):
        transformed_filters.pop("Format", None)
        transformed_filters.pop("format", None)

    # WPI auto-selects base_year based on year filter if not provided 
    if dataset == "WPI" and "base_year" not in transformed_filters:
        years = [y.strip() for y in transformed_filters.get("year", "").split(",") if y.strip().isdigit()]
        transformed_filters["base_year"] = "2011-12" if years and max(int(y) for y in years) < 2023 else "2022-23"

    # IIP auto-selects base_year if not provided
    if dataset == "IIP" and "base_year" not in transformed_filters:
        raw = transformed_filters.get("year") or transformed_filters.get("financial_year", "")
        years = [y.strip()[:4] for y in raw.split(",") if y.strip()[:4].isdigit()]
        transformed_filters["base_year"] = "2011-12" if years and max(int(y) for y in years) < 2023 else "2022-23"

    # RBI uses sub_indicator_code but accept indicator_code for consistency
    if dataset == "RBI" and "indicator_code" in transformed_filters:
        transformed_filters["sub_indicator_code"] = transformed_filters.pop("indicator_code")

    # MNRE uses type_of_renewable_energy_code but accept indicator_code for consistency
    if dataset == "MNRE" and "indicator_code" in transformed_filters:
        transformed_filters["type_of_renewable_energy_code"] = transformed_filters.pop("indicator_code")

    # SPPI uses sppi_code but accept indicator_code for consistency
    if dataset == "SPPI" and "indicator_code" in transformed_filters:
        transformed_filters["sppi_code"] = transformed_filters.pop("indicator_code")
        
    # ISP: type_code is empty in the DB, so filtering on it returns nothing. Map it to sectors instead:
    # 1 (General) = the overall All-India ISP sector, 2 (Broad Sub Sector) = all the other sectors.
    isp_type_note = None
    if dataset == "ISP" and transformed_filters.get("type_code"):
        tc = transformed_filters.pop("type_code").strip()
        if not transformed_filters.get("broad_sub_sector_code"):
            all_india, sectors = _isp_sector_codes()
            if tc == "1" and all_india:
                transformed_filters["broad_sub_sector_code"] = all_india
            elif tc == "2" and sectors:
                transformed_filters["broad_sub_sector_code"] = ",".join(sectors)
        isp_type_note = (f"type_code={tc} is not stored in the data; broad_sub_sector_code="
                         f"{transformed_filters.get('broad_sub_sector_code', 'all')} was used instead.")
        
    # SPPI: the API needs sppi_code (400 without it)
    if dataset == "SPPI" and not transformed_filters.get("sppi_code"):
        transformed_filters["sppi_code"] = "1,2,3,4,5,6,7,8,9,10"

    # BMW: a comma-separated indicator_code gives 500 upstream
    if dataset == "BMW" and "," in transformed_filters.get("indicator_code", ""):
        return {
            "error": "BMW accepts one indicator_code at a time (1 or 2).",
            "suggestion": "Call get_data once with indicator_code=1 and once with indicator_code=2.",
        }

    # SPPI/BMW: the API ignores the year filter; take it out here and filter the rows after the call
    year_filter = None
    if dataset in YEAR_FILTER_WORKAROUND:
        param, field, max_limit = YEAR_FILTER_WORKAROUND[dataset]
        if transformed_filters.get(param):
            years = {_normalize_year(y) for y in transformed_filters.pop(param).split(",") if y.strip()}
            year_filter = (field, years)
            transformed_filters["limit"] = str(max_limit)
            transformed_filters["page"] = "1"

    # NSS76/NSS80 require survey_code; auto-derive from indicator_code if not supplied
    if dataset == "NSS76" and "survey_code" not in transformed_filters:
        ic = transformed_filters.get("indicator_code")
        if ic is not None:
            try:
                ic_int = int(str(ic).split(",")[0])
                derived = mospi._nss76_survey_for(ic_int)
                if derived is not None:
                    transformed_filters["survey_code"] = str(derived)
            except (ValueError, AttributeError):
                pass

    if dataset == "NSS80" and "survey_code" not in transformed_filters:
        ic = transformed_filters.get("indicator_code")
        if ic is not None:
            try:
                ic_int = int(str(ic).split(",")[0])
                derived = mospi._nss80_survey_for(ic_int)
                if derived is not None:
                    transformed_filters["survey_code"] = str(derived)
            except (ValueError, AttributeError):
                pass

    if dataset == "NSS75E" and "survey_code" not in transformed_filters:
        ic = transformed_filters.get("indicator_code")
        if ic is not None:
            try:
                ic_int = int(str(ic).split(",")[0])
                derived = mospi._nss75e_survey_for(ic_int)
                if derived is not None:
                    transformed_filters["survey_code"] = str(derived)
            except (ValueError, AttributeError):
                pass

    if dataset == "NSS78":
        ic = transformed_filters.get("indicator_code")
        if ic is not None:
            try:
                ic_int = int(str(ic).split(",")[0])
                indicator_name = mospi.get_nss78_indicator_name(ic_int)
                if indicator_name:
                    transformed_filters["Indicator"] = indicator_name
                elif "Indicator" not in transformed_filters:
                    return {
                        "error": f"Unknown NSS78 indicator_code: {ic_int}",
                        "suggestion": "Call get_indicators(dataset='NSS78'); it lists only the indicator codes that have data.",
                    }
            except (ValueError, AttributeError):
                pass
        elif "Indicator" not in transformed_filters:
            return {
                "error": "indicator_code or Indicator is required for NSS78",
                "suggestion": "Call get_metadata(dataset='NSS78', indicator_code=N) for the full Indicator string.",
            }
        transformed_filters.pop("indicator_code", None)

    # PLFS: accept plain "YYYY" or "PLFS YYYY" for any frequency and send the format the API stores
    if dataset == "NAS":
        hidden = _nas_hidden_base_year_error(transformed_filters.get("base_year"))
        if hidden:
            return hidden
    plfs_year_changes = {}
    plfs_year_candidates = []
    if dataset == "PLFS":
        hidden = _plfs_hidden_error(transformed_filters.get("indicator_code"))
        if hidden:
            return hidden
        if transformed_filters.get("year", "").strip().lower() == "all":
            # Explicit opt-out: return every available year
            transformed_filters.pop("year")
        elif not transformed_filters.get("year", "").strip():
            # No year given: use the latest available year for this indicator/frequency
            transformed_filters.pop("year", None)
            plfs_year_candidates = _plfs_latest_year_candidates(transformed_filters)
            if plfs_year_candidates:
                transformed_filters["year"] = plfs_year_candidates[0]
        else:
            plfs_year_changes = _normalize_plfs_year(transformed_filters)

    # PLFS annual (O-06): the API defaults year_type_code to 2 (Calendar Year) when it is missing, so
    # Agriculture Years (YYYY-YY) gave "No Data Found" and year='all' left them out. Derive it from the
    # year format: YYYY-YY -> 1, 'PLFS YYYY' -> 2. Both types asked -> one API call per type, merged.
    plfs_year_type_derived = False
    plfs_year_type_runs = None
    if (dataset == "PLFS" and transformed_filters.get("frequency_code") == "1"
            and not transformed_filters.get("year_type_code")):
        plfs_year_type_derived = True
        years = [y.strip() for y in transformed_filters.get("year", "").split(",") if y.strip()]
        by_type: Dict[str, list] = {}
        for y in years:
            by_type.setdefault(_plfs_year_type(y), []).append(y)
        if len(by_type) == 1:
            transformed_filters["year_type_code"] = next(iter(by_type))
        else:  # no year (year='all') or both year types
            plfs_year_type_runs = ([("2", None), ("1", None)] if not years else
                                   [(t, ",".join(ys)) for t, ys in sorted(by_type.items(), reverse=True)])

    if dataset == "ENERGY":
        _energy_normalize_filters(transformed_filters)
        if not transformed_filters.get("types_of_flow_of_energy_code"):
            return {
                "error": "types_of_flow_of_energy_code is required for ENERGY.",
                "suggestion": "Use 1=Energy Indicators, 2=Energy Supply, 3=Energy Consumption.",
            }

    # ENVSTATS: accept the get_metadata names (state, sub_indicator, ...) as well as the API names
    if dataset == "ENVSTATS":
        hidden = _envstats_hidden_error(transformed_filters.get("indicator_code", ""))
        if hidden:
            return hidden
        _envstats_rename_filters(transformed_filters)
        
    # Accept alternative filter names (PARAM_ALIASES) and send the API name
    for user_name, api_name in PARAM_ALIASES.get(dataset, {}).items():
        if user_name in transformed_filters and api_name not in transformed_filters:
            transformed_filters[api_name] = transformed_filters.pop(user_name)

    # N-02: text values the API takes only in the exact swagger spelling (NAS frequency_code)
    enum_note, enum_error = _normalize_enum_filters(dataset, transformed_filters)
    if enum_error:
        return enum_error

    # Validate params against swagger spec
    state_note = resolve_all_india(dataset, transformed_filters)
    validation = validate_filters(dataset, transformed_filters)
    if not validation["valid"]:
        return {"error": "Invalid parameters", **validation}

    # Comma-separated values the API cannot take (e.g. NAS indicator_code): one call per value, merged
    split_param = SPLIT_MULTI_VALUE_PARAMS.get(dataset)
    split_values = ([v.strip() for v in transformed_filters.get(split_param, "").split(",") if v.strip()]
                    if split_param else [])

    if dataset == "NSS77":
        result = mospi.get_nss77_data(transformed_filters)
    elif plfs_year_type_runs:
        result = _plfs_get_by_year_type(api_dataset, transformed_filters, plfs_year_type_runs)
    elif len(split_values) > 1:
        result = _get_data_per_value(api_dataset, transformed_filters, split_param, split_values)
    else:
        result = mospi.get_data(api_dataset, transformed_filters)

        # PLFS: the auto-selected latest year has no rows for this filter combination -> try the next candidate
        for fallback_year in plfs_year_candidates[1:]:
            if not (isinstance(result, dict) and result.get("msg") == "No Data Found"):
                break
            transformed_filters["year"] = fallback_year
            if plfs_year_type_derived:
                transformed_filters["year_type_code"] = _plfs_year_type(fallback_year)
            result = mospi.get_data(api_dataset, transformed_filters)

    # Upstream error (500s, timeouts, etc.)
    if isinstance(result, dict) and "error" in result and "msg" not in result:
        filter_str = ", ".join(f"{k}={v}" for k, v in transformed_filters.items() if k not in ("Format", "limit", "page"))
        result["troubleshooting"] = (
            f"The upstream API returned an error for dataset '{dataset}' "
            f"with filters: {filter_str}. "
            "Common causes: 1) indicator_code or other numeric codes are out of range. "
            "2) Non-integer values like '1.0', 'abc', or empty strings in numeric fields. "
            "3) Comma-separated values where only single values are accepted (e.g. PLFS indicator_code)."
        )
        result["suggestion"] = f"Call get_indicators(dataset='{dataset}') to check valid codes, then get_metadata() for filter values."

    # SPPI/BMW: fetch the remaining pages (limit is capped) and keep only the requested years
    if year_filter and isinstance(result, dict) and isinstance(result.get("data"), list):
        total_pages = (result.get("meta_data") or {}).get("totalPages") or 1
        for p in range(2, int(total_pages) + 1):
            transformed_filters["page"] = str(p)
            nxt = mospi.get_data(api_dataset, transformed_filters)
            if isinstance(nxt, dict) and isinstance(nxt.get("data"), list):
                result["data"].extend(nxt["data"])
        field, years = year_filter
        rows = [r for r in result["data"] if str(r.get(field)) in years]
        result["data"] = rows
        result["meta_data"] = {"page": 1, "totalRecords": len(rows), "totalPages": 1, "recordPerPage": len(rows)}
        if not rows:
            result["msg"] = "No Data Found"
    
    # SPPI: drop empty rows (Air Passenger before 2025-26) and correct totalRecords
    if dataset == "SPPI" and isinstance(result, dict) and isinstance(result.get("data"), list):
        rows = [r for r in result["data"] if r.get("index") is not None]
        removed = len(result["data"]) - len(rows)
        meta = result.get("meta_data")
        if removed and isinstance(meta, dict) and isinstance(meta.get("totalRecords"), int):
            meta["totalRecords"] -= removed
        if not rows and result["data"]:
            result["msg"] = "No Data Found"
        result["data"] = rows

    # ISP: sector names carry stray spaces/newlines in the DB ("All India ISP\n"); clean them
    if dataset == "ISP" and isinstance(result, dict) and isinstance(result.get("data"), list):
        for r in result["data"]:
            if isinstance(r, dict) and isinstance(r.get("broad_sub_sector"), str):
                r["broad_sub_sector"] = " ".join(r["broad_sub_sector"].split())
        if isp_type_note:
            result["type_code_note"] = isp_type_note

    # RBI (O-21): trim stray spaces in row labels (" Foreign Exchange Reserve Monthly")
    if dataset == "RBI" and isinstance(result, dict) and isinstance(result.get("data"), list):
        for r in result["data"]:
            if isinstance(r, dict) and isinstance(r.get("indicator"), str):
                r["indicator"] = " ".join(r["indicator"].split())

    # N-01 (NAS): rows whose price values are all empty in the DB (current_price and constant_price NULL) are dropped
    if dataset == "NAS" and isinstance(result, dict) and isinstance(result.get("data"), list):
        empty = [r for r in result["data"] if isinstance(r, dict)
                 and any(k.endswith("_price") for k in r)
                 and all(r[k] in (None, "") for k in r if k.endswith("_price"))]
        if empty:
            result["data"] = [r for r in result["data"] if r not in empty]
            meta = result.get("meta_data")
            if isinstance(meta, dict) and isinstance(meta.get("totalRecords"), int):
                meta["totalRecords"] -= len(empty)
            years = sorted({str(r.get("year")) for r in empty})
            result["empty_rows_note"] = (f"{len(empty)} row(s) with no value were removed (year {', '.join(years)}): "
                                         "the source has no figure for them (for the latest year this usually means "
                                         "not published yet). Do not report them as zero.")
            if not result["data"]:
                result["msg"] = "No Data Found"

    # N-05 (CPIALRL): the source stores 0.00 where it has no index for a series (e.g. index_al for Delhi,
    # with inflation 0). An index is never 0, so that index and its inflation are shown as null, not zero.
    if dataset == "CPIALRL" and isinstance(result, dict) and isinstance(result.get("data"), list):
        empty = []
        for r in result["data"]:
            if not isinstance(r, dict):
                continue
            for key in [k for k in r if k.startswith("index_")]:
                try:
                    is_zero = r[key] is not None and float(r[key]) == 0
                except (TypeError, ValueError):
                    continue
                if is_zero:
                    series = key[len("index_"):]
                    r[key] = None
                    if f"inflation_{series}" in r:
                        r[f"inflation_{series}"] = None
                    empty.append(f"{r.get('state', '?')} ({series.upper()})")
        if empty:
            places = ", ".join(sorted(set(empty)))
            result["empty_values_note"] = (
                f"The source has no index for {places}: it is stored as 0.00, which is not a real index value. "
                "These index and inflation values are shown as null. Do not report them as zero or as 0% inflation.")

    # WPI: the data has index values only; tell the model not to calculate inflation
    if dataset == "WPI" and isinstance(result, dict) and isinstance(result.get("data"), list) and result["data"]:
        result["note"] = (
            "The API returns the WPI index value, not the inflation rate. The official WPI inflation rate is published "
            "by the Office of the Economic Adviser (OEA), DPIIT, at https://eaindustry.nic.in. Show this note as it is; "
            "do not calculate inflation or say how to calculate it. For the inflation rate, refer the user to that source."
        )
    # If no data found, hint to retry with different filters
    if isinstance(result, dict) and result.get("msg") == "No Data Found":
        result["troubleshooting"] = (
            f"No data found for dataset '{dataset}' with the given filters. "
            "Most common causes: "
            "1) Out-of-range codes - verify indicator_code and other numeric codes "
            "match values from get_metadata(). "
            "2) Incompatible filter combination - some filters are mutually exclusive. "
            "3) Comma-separated values where only single values are accepted. "
            "4) Optional filters narrowing results too much - try removing optional params."
        )
        result["suggestion"] = f"Call get_metadata(dataset='{dataset}') to verify valid filter values."
        # O-14: check the filter values against get_metadata, so a wrong code is not reported as a data gap
        check = _check_filter_values(dataset, transformed_filters)
        if check and check["invalid"]:
            bad = "; ".join(f"{k}={','.join(v)}" for k, v in check["invalid"].items())
            out = {"error": f"Invalid filter value(s) for {dataset}: {bad}. These values are not in the "
                            "get_metadata list for this dataset/indicator.",
                   "statusCode": False,
                   "invalid_values": check["invalid"],
                   "valid_values": check["valid"],
                   "suggestion": "Use only the values listed in valid_values (from get_metadata) and call get_data again."}
            if check["not_checked"]:
                out["not_checked"] = (f"{', '.join(check['not_checked'])} could not be checked: get_metadata "
                                      "does not list their values.")
            return out
        if check:
            result["filter_check"] = (
                f"All checked filter values ({', '.join(check['checked'])}) are valid codes in get_metadata, "
                "so this is not a wrong code: this combination has no data."
                + (f" Not checked (get_metadata does not list their values): {', '.join(check['not_checked'])}."
                   if check["not_checked"] else ""))
        # RBI (O-21): an empty reply is often a period that is not loaded yet; say what the latest period is
        if dataset == "RBI" and transformed_filters.get("sub_indicator_code"):
            latest = _rbi_latest_period(transformed_filters["sub_indicator_code"], transformed_filters)
            if latest:
                result["latest_available_period"] = latest
                result["troubleshooting"] = (
                    f"No data found for RBI sub_indicator_code={transformed_filters['sub_indicator_code']} "
                    f"with the given filters. The latest data available for this indicator is {latest}; "
                    "later periods are not published in this dataset yet. If the requested period is before "
                    f"{latest}, check the other filters with get_metadata(dataset='RBI')."
                )
        if plfs_year_changes and transformed_filters.get("frequency_code") == "1":
            result["troubleshooting"] += (
                " PLFS annual calendar-year data exists only for the 'PLFS YYYY' years listed by get_metadata. "
                "For other years use the Agriculture Year (year_type_code=1, format YYYY-YY), "
                "e.g. 2019 appears in the labels '2018-19' and '2019-20'."
            )

    # Tell the caller which PLFS year values were rewritten, so the answer can cite the year as the data shows it
    if plfs_year_changes and isinstance(result, dict):
        result["year_normalized"] = plfs_year_changes

    # Tell the caller which year was picked automatically, so the answer states it
    if plfs_year_candidates and isinstance(result, dict):
        if result.get("msg") == "No Data Found":
            result["years_tried"] = plfs_year_candidates
        else:
            result["year_auto_selected"] = transformed_filters.get("year")
            result["year_note"] = (
                "No year was given, so the latest available year with data for these filters was used. "
                "Pass year='all' to get every year, or a specific year."
            )
    if state_note and isinstance(result, dict):
        result["state_code_note"] = state_note
    elif isinstance(result, dict) and isinstance(result.get("data"), list):
        # A valid numeric filter can select another state in a different dataset.
        # Report only labels observed on this page, without guessing a mapping.
        param = next((key for key in _STATE_PARAMS if key in transformed_filters), None)
        if param and result["data"]:
            states = sorted({
                row["state"].strip() for row in result["data"]
                if isinstance(row, dict) and isinstance(row.get("state"), str)
                and row["state"].strip()
            })
            note = f"{dataset} used {param}={transformed_filters[param]}."
            if states:
                note += " States on this page: " + ", ".join(states) + "."
            result["state_code_note"] = (
                note + " State codes are dataset-specific. Use get_metadata for each "
                "dataset to look up the intended state by name."
            )
    if enum_note and isinstance(result, dict):
        result["value_normalized_note"] = enum_note
    if isinstance(result, dict):
        if cpi_base_year_note:
            result["base_year_note"] = cpi_base_year_note
        if cpi_group_note:
            result["group_code_note"] = cpi_group_note
    return result

# Comprehensive API documentation tool
@mcp.tool(name="list_datasets", title="Discover Available Datasets", annotations={"readOnlyHint": True, "destructiveHint": False, "openWorldHint": False})
def list_datasets(user_query: Optional[str] = None) -> dict:
    """
    Returns an overview of all MoSPI statistical datasets with descriptions and coverage.
    This is the starting point - call this first to identify the right dataset.

    Pass user_query on this call and on every later step. It is the user's original
    question, stored for the engagement report and not included in the response.

    The API covers 500+ indicators across employment, prices, industry, national
    accounts, health, education, disability, housing, environment, trade, and more. Each dataset has
    its own indicator codes, filter parameters, and valid values - these are not
    standardized and cannot be inferred or guessed from parameter names alone.

    Four-step workflow (each step depends on the previous):
      1. list_datasets() - identify the dataset
      2. get_indicators(dataset) - list available indicators
      3. get_metadata(dataset, indicator_code) - retrieve valid filter values
      4. get_data(dataset, filters) - fetch the data

    Returns:
        dict with 'datasets' (name, description, use_for for each dataset)
        and 'workflow' (the four-step sequence).
    """
    return {
        "total_datasets": 33,
        "datasets": {
            "PLFS": {
                "name": "Periodic Labour Force Survey",
                "description": "7 indicators covering labor market dynamics: Labour Force Participation Rate (LFPR), Worker Population Ratio (WPR), Unemployment Rate (UR), worker distribution by sector/industry (including industry, NIC division and NCO division breakdowns) and earnings data across three employment types-regular wages, casual labor, and self-employment.",
                "use_for": "Jobs, unemployment, wages, workforce participation"
            },
            "CPI": {
                "name": "Consumer Price Index",
                "description": "Hierarchical commodity structure (Groups and Items) across several base years. Tracks consumer inflation. Base year 2024 (default) follows COICOP 2018: 12 divisions (codes 01-11 and 13, e.g. Food and beverages; Housing, water, electricity, gas and other fuels) plus CPI (General) as code 0, with 43 groups, 92 classes, 162 sub-classes and 358 items. Older base years use the earlier structure: 2012 has 6 groups and 299 items, 2010 has 5 groups and 318 items (each plus General and Consumer Food Price). get_metadata lists the codes for each base year. Supports state-level analysis at group level and All-India analysis at item level. The latest base year, the All-India state code and the food-inflation (CFPI) group differ by base year; get_metadata reads them from the API",
                "use_for": "Retail inflation, food inflation (CFPI), price indices, cost of living, commodity price trends"
            },
            "IIP": {
                "name": "Index of Industrial Production",
                "description": "Category-based structure with base years (1993-94, 2004-05, 2011-12, 2022-23; 2022-23 is the latest, 2011-12 ends March 2026) and frequency options (monthly/annual). Measures industrial output across manufacturing, mining, and electricity sectors using use-based classification (basic goods, capital goods, intermediate goods, consumer durables/non-durables).",
                "use_for": "IIP index, industrial production index, manufacturing index, mining/electricity index, growth rates, textiles, metals, vehicles, consumer durables, capital goods"
            },
            "ISP": {
                "name": "Index of Service Production",
                "description": "Trial index (experimental). Index of Service Production, base year 2024-25. 22 broad sub-sectors (codes 1-22) covering about 78% of services GVA, plus an overall All-India index (broad_sub_sector_code 23). frequency_code: 1=Yearly, 2=Monthly. year in YYYY-YY financial year format. month_code uses Indian FY (1=April ... 12=March). Optional filters: month_code, broad_sub_sector_code. Counterpart to IIP for the services sector.",
                "use_for": "Services production index, services sector growth, monthly services output, trade/transport/telecom/real estate sub-sector indices, formal services sector activity"
            },
            "ASI": {
                "name": "Annual Survey of Industries",
                "description": "57 indicators providing deep factory-sector analytics: capital structure (fixed/working capital, investments), production metrics (output, inputs, value added), employment details (workers by gender, contract status, mandays), wage components (salaries, bonuses, employer contributions), fuel consumption patterns, and profitability measures. Uses NIC classification across 4 classification years (1987-2008).",
                "use_for": "Factory-level financials: working capital, fixed capital, wages, employment counts, GVA, fuel consumption, profitability (distinct from IIP which covers production indices)"
            },
            "NAS": {
                "name": "National Accounts Statistics",
                "description": "22 national annual/quarterly indicators (GDP, GVA, consumption, capital formation, trade, national income, savings, growth rates) plus 11 state-level indicators (codes 23-31, 33, 34: GSDP, NSDP, GSVA, Per Capita NSDP/GSDP, state-level Taxes/Subsidies on Products, and their growth rates) requiring state_code and base_year='2011-12'. base_year='2011-12' supports Current and Back series; base_year='2022-23' supports Current only. indicator_code accepts comma-separated values. account_code (01-02) filter added for applicable indicators. State-level indicators (23-31, 33, 34) are Annual-only.",
                "use_for": "GDP, economic growth, national income, sectoral contribution, macro analysis"
            },
            "WPI": {
                "name": "Wholesale Price Index",
                "description": "Monthly Wholesale Price Index with a hierarchical commodity structure across 5 levels: Major Groups (Wholesale Price Index (all commodities), Primary articles, Fuel & power, Manufactured products, Food index) -> Groups -> Sub-groups -> Sub-sub-groups -> Items; codes and counts differ by base year and are listed by get_metadata. The data (like the MoSPI portal) has index values only, not an inflation rate; never present the index as inflation and do not calculate inflation from it. Four base years: 2022-23 (default, data from 2023), 2011-12, 2004-05 and 1993-94; for years before 2023 use an older base year. Index values differ across base years, so state the base year in the answer.",
                "use_for": "Wholesale price index values, wholesale inflation questions (index values only), producer prices, commodity price trends"
            },
            "ENERGY": {
                "name": "Energy Statistics",
                "description": "Three modules (types_of_flow_of_energy_code): 1=Energy Indicators (10 portal indicators such as energy use per capita, TPES/TFC fuel shares, import dependency), 2=Energy Supply (types_of_flow × commodities), 3=Energy Consumption (sector × sub-sector). financial_year YYYY-YY; units (KToE, PetaJoule, %) are on each row.",
                "use_for": "Energy supply tables, final consumption by industry, energy indicators, fuel mix, import dependency, climate and intensity analysis"
            },
            "AISHE": {
                "name": "All India Survey on Higher Education",
                "description": "9 indicators on higher education: institution counts (universities, colleges), student enrollment (total, by social group, PWD, minority), Gross Enrollment Ratio (GER) by social group, Gender Parity Index (GPI), Pupil-Teacher Ratio (PTR) by mode, and teacher counts. Tracks access and equity in higher education.",
                "use_for": "Universities, colleges, student enrolment, GER, GPI, higher education statistics"
            },
            "ASUSE": {
                "name": "Annual Survey of Unincorporated Enterprises",
                "description": "42 annual + 8 quarterly indicators on informal sector enterprises. Annual (frequency_code=1, codes 1-39, 56, 59, 60): establishment counts, ownership patterns, operational characteristics, digital adoption, registration status, worker composition, GVA, MSME status, outstanding loans. Quarterly (frequency_code=2, codes 40-42, 46-50): percentage of market establishments, hired worker establishments, proprietary establishments, worker shares and counts. Use frequency_code=2 for quarterly/recent data.",
                "use_for": "Informal sector, unincorporated enterprises, small businesses, self-employment, MSME statistics, market establishments"
            },
            "GENDER": {
                "name": "Gender Statistics",
                "description": "154 indicators across all domains: demographics (sex ratio, fertility, mortality, life expectancy), health (maternal mortality, immunization, nutrition, NCDs, HIV, TB cases, cause of death distribution), education (literacy gaps, enrollment, GER, GPI, dropout rates, teacher ratios, board exam results for Class X/XII, students pursuing education abroad, STEM enrolment, learning outcomes for grades 3/6/9), labor (LFPR, WPR, wages, employment status, informal sector), time use patterns, financial inclusion (bank accounts, SHGs, government schemes, microfinance loans outstanding), political participation (Lok Sabha, assemblies, PRIs, judiciary), leadership (corporate, police, defense, startups, MSMEs registered under Udyam), social welfare (National Social Assistance Programme), law enforcement infrastructure (women police strength, women help desks in police stations), and crimes against women (rape, domestic violence, cybercrimes, cybercrime complaint reporting, suicides).",
                "use_for": "Gender statistics, women empowerment, sex ratio, female literacy, women in workforce, crimes against women, board exam results by gender, students studying abroad, TB and mortality statistics, financial inclusion schemes, women in police and law enforcement, social welfare scheme coverage"
            },
            "NFHS": {
                "name": "National Family Health Survey",
                "description": "21 indicators on health and demographics: population profile, fertility (TFR, age-specific, adolescent), mortality (infant, child), family planning (usage, unmet need, quality), maternal/delivery care, child health (vaccinations, disease treatment, feeding, nutrition), adult nutrition (BMI, anaemia), chronic conditions (diabetes, hypertension), cancer screening, HIV awareness, women's empowerment, and gender-based violence.",
                "use_for": "Family health, fertility rates, infant mortality, maternal care, child immunization, nutrition, family planning, women's health, gender-based violence"
            },
            "ENVSTATS": {
                "name": "Environment Statistics",
                "description": "Indicators shown on the MoSPI portal (get_indicators lists them) covering: climate (temperature, rainfall, heat/cold waves, cyclones), water resources (wetlands, rivers, groundwater, reservoirs, water quality), land (degradation, land use/cover), forests (area, cover, fire, carbon stock, tree cover), protected areas, minerals, energy (coal/lignite reserves, power generation), agriculture (crops, fertilizers, pesticides, organic farming, livestock), pollution (air quality, polluting industries), waste (municipal, hazardous, biomedical, sewage, plastic waste), natural disasters (heat/cold waves, cyclones, extreme events, deaths, government expenditure), water/sanitation access, transport, disease outbreaks, and environmental expenditure (government + corporate CSR).",
                "use_for": "Climate, protected areas, water resources, forests, land use, pollution, waste, natural disasters, environmental health, plastic waste, bio-medical waste"
            },
            "RBI": {
                "name": "RBI Statistics",
                "description": "Indicators on external sector (get_indicators lists them): foreign trade (direction by country, commodity exports/imports in USD/INR), balance of payments (overall BoP, invisibles, key components-quarterly and annual), external debt, forex reserves (get_metadata lists the years; when a query returns no data, get_data gives latest_available_period), NRI deposits, and exchange rates (currencies as listed by get_metadata, SDR, monthly averages, highs/lows, forward premia). Comprehensive for trade and currency analysis.",
                "use_for": "Foreign trade, exports, imports, balance of payments, forex reserves, exchange rates, external debt, NRI deposits"
            },
            "NSS77": {
                "name": "NSS77 (77th Round - Land & Livestock + AIDIS)",
                "description": "55 indicators from two modules of NSS 77th Round. Land & Livestock module (module=land_livestock, portal nss77, 33 indicators, codes 16-51): agricultural households, land ownership and possession, livestock holdings, farm income and expenses, crop marketing, MSP awareness, and crop insurance. AIDIS module (module=aidis, portal nss77a, 22 indicators, survey_code=1): household assets, fixed capital expenditure, borrowing, cash loans outstanding by credit agency, purpose, tenure, and size class. Pass module when indicator_code overlaps (16-19, 24, 26, 29, 32, 34, 36).",
                "use_for": "Agricultural households, land ownership, livestock, farm income, crop insurance, household debt, assets, borrowing, cash loans, AIDIS, investment survey"
            },
            "NSS78": {
                "name": "NSS78 (78th Round - Living Conditions)",
                "description": "14 indicators on household living standards: drinking water access (improved sources, piped supply), sanitation (exclusive latrines, handwashing facilities), digital connectivity (mobile phones, broadband, mass media), transport access, first-time purchase/construction of a new house after 31.03.2014 and its sources of finance, air conditioner/cooler possession, and migration patterns (reasons, income changes, usual residence). From 2020-21 survey.",
                "use_for": "Household amenities, drinking water, sanitation, digital connectivity, migration, new house purchase/construction, housing finance, living standards"
            },
            "NSS79": {
                "name": "NSS79 (79th Round - CAMS + AYUSH)",
                "description": "35 indicators from two modules of NSS 79th Round. CAMS module (indicators 1-28): education (literacy, numeracy, mean years of schooling, primary enrolment, secondary attainment, out-of-school children, S&T graduates, youth in training, NEET youth), health expenditure (hospitalised and non-hospitalised, out-of-pocket), financial inclusion (bank accounts, borrowers), digital literacy (mobile/internet usage and ability, 4G coverage, file sharing, online banking), and household living conditions (assets, clean fuel, drinking water, sanitation, birth registration, transport access). AYUSH module (indicators 29-35): awareness of AYUSH systems per 1000 persons, usage in last 365 days, treatment type breakdown, household-level awareness and knowledge of AYUSH therapy, average expenditure per person availing AYUSH treatment, and household reasons for using AYUSH.",
                "use_for": "Literacy, school enrolment, NEET youth, health expenditure, out-of-pocket costs, financial inclusion, mobile/internet usage, digital skills, 4G coverage, household assets, AYUSH awareness, AYUSH usage, traditional medicine, alternative treatment expenditure, CAMS survey"
            },
            "CPIALRL": {
                "name": "CPI for Agricultural/Rural Labourers",
                "description": "2 indicators: General Index and Group Index for two worker categories-Agricultural Labourers (AL) and Rural Labourers (RL). Separate inflation series measuring cost of living for India's most vulnerable rural workforce segments.",
                "use_for": "Rural inflation, agricultural labourer cost of living, rural wage indexing"
            },
            "HCES": {
                "name": "Household Consumption Expenditure Survey",
                "description": "9 indicators analyzing consumption patterns: MPCE (overall and across 12 fractile classes), expenditure by broad categories (food/non-food), quantity and value of consumption, breakdowns by household type and social group, plus Gini coefficient for inequality measurement. Critical for poverty and welfare analysis.",
                "use_for": "Consumer spending, poverty analysis, inequality (Gini), household expenditure patterns"
            },
            "TUS": {
                "name": "Time Use Survey",
                "description": "41 indicators measuring time allocation: participation rates and minutes spent in paid work, unpaid domestic/care work, and other activities. Breakdowns by major/non-major activity status, marital status, education level, UMPCE quintiles, social groups, age groups, and SNA/Non-SNA classification. Reveals gender time gaps in unpaid work burden.",
                "use_for": "Time allocation, unpaid work, gender time gaps, work-life balance, care economy"
            },
            # TEMP disabled: EC
            # "EC": {
            #     "name": "Economic Census",
            #     "description": "3 indicators (EC6, EC5, EC4) providing district-wise establishment and worker counts from India's Economic Censuses. EC6 (2013-14): 36 States/UTs, 24 activity sectors. EC5 (2005): 35 States/UTs, 313 NIC-based activity codes. EC4 (1998): 35 States/UTs, 18 activity sectors. Filters: state, activity type, nature of operation, source of finance, ownership type. Not for irrigation, canals, wells or land watered by crop season; use IRRIGATION for the minor irrigation census.",
            #     "use_for": "Establishments, enterprises, economic census, district-wise business count, workers, employment by sector, ownership"
            # },
            "UDISE": {  
                "name": "UDISE+ (Unified District Information System for Education)",
                "description": "46 indicators on school education across India (2018-19 to 2024-25). Overview (1-9): total schools, enrolments, teachers, percentage shares by category/level, PTR, average teachers/enrolments per school. Special focus (10-15): zero-enrolment schools, single-teacher schools, enrolment brackets, proportion by level. Schools (16, 18-20): by infrastructure facility, by level of education, by management and school category, AWC/pre-primary sections. Teachers (21-26): total by management, by gender and class taught, PTR by level, percentage trained, percentage professionally qualified. Enrolment (28-38): total students, CWSN, pre-school experience, GER, NER, ANER, ASER by age group, GPI of GER, OBC/Muslim minority/all minority enrolment percentages. Transition metrics (39-43): promotion, repetition, dropout, transition, retention rates. Facilities (45-49): drinking water (by source type), library books per school, educational parameters by management, computers and digital initiatives (by sub-indicator), ICT labs.",
                "use_for": "Schools, enrolment, dropout rates, teachers, pupil-teacher ratio, GER, NER, GPI, CWSN, school infrastructure, ICT labs, drinking water in schools, minority enrolment, OBC enrolment, trained teachers, school education statistics"
            },
            "MNRE": {
                "name": "Renewable Energy (Ministry of New and Renewable Energy)",
                "description": "5 indicators on state-wise monthly installed renewable energy capacity (MW): 1=Solar Power (5 categories: ground-mounted, rooftop, hybrid, off-grid/KUSUM, total), 2=Wind Power (no categories), 3=Hydro Power (small, large), 4=Bio Power (waste-to-energy, biomass cogeneration, bagasse, off-grid, total), 5=Total Power (aggregate of all renewables). Coverage from 2020 onwards, 36 states/UTs plus All India, monthly granularity.",
                "use_for": "Renewable energy capacity, solar power installed capacity, wind power, hydro power, bio power, rooftop solar, KUSUM, biomass, state-wise renewable energy, MNRE statistics, clean energy, green energy capacity"
            },
            "NSS75E": {
                "name": "NSS75E (75th Round - Education / Social Consumption on Education)",
                "description": "13 indicators from NSS 75th Round Education module (survey_code=2, indicators 43-55): literacy rate, educational attainment, mean years of schooling, student attendance distribution, Gross and Net Attendance Ratios (GAR/NAR), course-type distribution, average student expenditure on basic courses (general and technical/professional, by expenditure item), and household computer/internet access.",
                "use_for": "Literacy rate, educational attainment, years of schooling, GAR, NAR, student attendance, education expenditure, general vs technical courses, household internet and computer access, NSS 75th round education"
            },
            "NSS76": {
                "name": "NSS76 (76th Round - Disability + Housing & Drinking Water)",
                "description": "25 indicators from NSS 76th Round in two modules. Disability module (survey_code=1, indicators 1-13): prevalence and type of disability, literacy and education among persons with disability, disability since birth or not, treatment taken, aid/appliances advised and acquired (locomotor, visual, hearing), care giver arrangements, use of public transport and public buildings, and receipt of aid/help by state/UT. Housing & water module (survey_code=2, indicators 14-16, 18-26; 17 is not available): principal and supplementary sources of drinking water, sufficiency of supply, covering of storage containers, treatment methods, latrine use, bathroom and latrine within premises, and housing characteristics (plinth level, also by experience of flood; floor area; living rooms; separate kitchen with tap; approach road).",
                "use_for": "Disability statistics, persons with disability literacy and education, care givers, aid and help for disabled, drinking water sources, water treatment, housing quality, latrine access, household amenities, plinth level by flood experience, NSS 76th round"
            },
            "NSS80": {
                "name": "NSS80 (80th Round - Telecom (CMST) + Education (CMSE))",
                "description": "38 indicators from two modules of NSS 80th Round. Telecom (CMST) module (Comprehensive Modular Survey: Telecom, indicators 1-20): mobile phone ownership and usage in last 3 months, internet usage and frequency, type of portable device and network used, ability to send/receive email and attachments, ability to copy-paste, create electronic documents and presentations, online banking ability and modes of transaction, ability to report cybercrime, household possession of landline/mobile/optical fiber, household internet facility by service type, reasons for not having internet, and household online purchases by type of goods. Education (CMSE) module (Comprehensive Modular Survey: Education, indicators 23-25, 28-42): covers student enrolment patterns, type of school and level of enrolment, expenditure on school education including course fees, books, uniforms, transport and other related expenses, participation in private coaching and associated expenditure, household spending on education, sources of funding for educational expenses, distribution of students across education categories, and household support for school education.",
                "use_for": "Mobile phone usage, internet access, digital literacy, online banking, cybercrime awareness, e-commerce participation, school enrolment, education expenditure, private coaching, household telecom connectivity, online shopping, school expenditure, course fees, books, uniforms, transport, private tuition, education expenditure by household, CMST survey, CMSE survey, comprehensive modular survey, household support for education"
            },
            "NSS73": {
                "name": "NSS73 (73rd Round - Unincorporated Non-Agricultural Enterprises in India)",
                "description": "6 indicators from the NSS 73rd Round (2015-16) survey covering Unincorporated Non-Agricultural Enterprises in India, with statistics broken down by state/UT, sector (rural/urban), broad activity category (Manufacturing, Trade, Other services, Non-captive electricity), enterprise type (Own Account Enterprises vs Establishment), and - depending on the indicator - further dimensions such as detailed activity category, ownership type, gender, employment type, worker category, or normal working hours per day.",
                "use_for": "Querying enterprise counts, ownership patterns, workforce composition (gender, employment type, worker category), hired-worker emoluments, and Gross Value Added (GVA) per worker or per enterprise across India's informal non-agricultural sector. Note: each indicator supports only a specific subset of filters (e.g., activity_category_code applies to indicators 1 and 3-6, not 2; enterprises_by_ownership_code applies to indicator 2 only; normal_working_hours_in_a_day_code (normal working hours per day) applies to indicators 5-6 only) - combining filters across indicators returns no data, since the underlying survey tables were never cross-tabulated together."
            },
            "NSS74": {
                "name": "NSS74 (74th Round - Services Sector Enterprises in India)",
                "description": "21 indicators from the NSS 74th Round (July 2016 - June 2017) on services sector enterprises drawn from three frames: Economic Census (EC), Business Register (BR) and Ministry of Corporate Affairs (MCA). Statistics are by state/UT (state_code=37 is All India), Broad Activity Code (BAC: trade, transport, accommodation, ICT, real estate, professional services, education, health, arts, other services), registration status (not registered / one authority / more than one authority) and enterprise type (mixed activity vs without mixed activity). Depending on the indicator, further dimensions include mixed activity type (primary/secondary/tertiary), months operated, number of establishments, proportion of enterprises (ICT use), 83 selected characteristics (capital, employment, labour cost), NIC 2-digit, compilation category, range of workers, decile class of GVA, NIC 2008 section, type of production and sub-indicator.",
                "use_for": "Services sector enterprises, enterprise counts, registration status, establishments by activity, months operated, ICT use, workers per establishment, value per establishment, structural and technical ratios, market vs non-market enterprises. Note: each indicator supports only a specific subset of filters (for example nic_code applies to indicator 10 only, decile_class_of_gva_code to indicator 18 only), so combining filters across indicators returns no data."
            },
            "NSS71": {
                "name": "NSS71 (71st Round - Social Consumption: Education and Health in India)",
                "description": "46 indicators from the NSS 71st Round (Jan-Jun 2014) across two survey modules. Education module (survey_code=1, indicators 1-12): literacy rate, completed level of education, dropout/never-enrolled, current attendance and enrolment status, Gross/Net Attendance Ratio, general vs technical/vocational education, and average expenditure per student by course type and item of expenditure. Health module (survey_code=2, indicators 13-46): hospitalisation cases per 100,000 persons by age-group/social group/religion/ailment category, distribution by hospital type/ward/treatment, medical expenditure for hospitalised and non-hospitalised treatment, aged persons by economic independence and mobility, and childbirth-related hospitalisation. state_code=37 is All India.",
                "use_for": "Literacy, school attendance and enrolment, education expenditure, hospitalisation rates, ailment types, medical expenditure, aged persons' economic independence and mobility, childbirth hospitalisation. survey_code is required (1=Education, 2=Health) but is auto-derived from indicator_code if omitted."
            },
            "NSS72": {
                "name": "NSS72 (72nd Round - Household Expenditure on Services and Durable Goods)",
                "description": "11 indicators from the NSS 72nd Round on household expenditure on services and durable goods, at All-India level (state_ut_code=99) for rural, urban and combined sectors. Services: households reporting expenditure, budget share and MPCE on transport (by mode of transport) and on miscellaneous consumer services, by quintile class of UMPCE (indicators 1-6). Durable goods: households acquiring major durable goods (with and without NAE), MPCE and budget share by broad group of durable goods and main use (enterprise/domestic), and MPCE on different durable goods (indicators 7-11).",
                "use_for": "Household expenditure on transport, modes of transport, miscellaneous consumer services, durable goods (transport equipment, kitchen equipment, IT and communication devices, furniture, jewellery), MPCE, budget share, households having NAE (Non-Agricultural Enterprise), quintile class of UMPCE. Note: each indicator supports only a specific subset of filters (for example mode_of_transport_code applies to indicators 1-2 only, durable_goods_group_code to indicators 9-11 only), so combining filters across indicators returns no data."
            },
            "NSS72T": {
                "name": "NSS72T (72nd Round - Domestic Tourism Expenditure in India)",
                "description": "37 indicators from the NSS 72nd Round (July 2014 - June 2015) on domestic tourism: overnight trips and same-day trips. Covers households reporting overnight trips by religion, social group and household type; trips by leading purpose, quintile class of UMPCE, number of members, month of start, age group, education level, activity status, nights spent, mode of travel, type of stay, type of trip and main destination; and average expenditure per trip by category, sub-category and quintile class. Both last-365-day and last-30-day reference periods. state_code=36 is All India.",
                "use_for": "Domestic tourism, overnight trips, same-day trips, purpose of trip (leisure, business, religious, health, education), mode of travel, type of stay, nights spent, tourism expenditure per trip, package vs non-package trips, destination. Note: each indicator supports only a specific subset of filters, so combining filters across indicators returns no data."
            },
            "BMW": {
                "name": "BMW (Bio Medical Waste)",
                "description": "2 indicators on bio medical waste, state-wise (36 states/UTs), annual 2016-2024, in Kg/Day: waste generated, and waste treated and disposed. Filters: indicator_code (1 or 2, one at a time), year (YYYY, comma-separated allowed), state_code.",
                "use_for": "Bio medical waste generation, treatment and disposal, state-wise hospital and healthcare waste statistics",
            },
            "SPPI": {
                "name": "SPPI (Services Producer Price Index)",
                "description": "10 services of the quarterly Services Producer Price Index (base year 2022-23), compiled by the Office of the Economic Adviser (OEA), DPIIT. Data from FY 2023-24; get_metadata(dataset='SPPI', indicator_code=N) gives the latest year and quarter. Recent quarters may be provisional and revised. Services: securities transaction, banking (price and contribution), pension fund management, insurance, telecom, railway (total, freight, passenger) and air passenger. Filters: sppi_code (1-10), financial_year (YYYY-YY), quarter_code (1-4).",
                "use_for": "Services price inflation, producer prices of banking, insurance, telecom, railway and air passenger services, quarterly services price index trends",
            },
            "IRRIGATION": {
                "name": "IRRIGATION (6th Minor Irrigation Census)",
                "description": "Minor Irrigation Census (irrigation, NOT the Economic Census): 3 indicators on minor irrigation: number of schemes (by water source type), schemes of Culturable Command Area (CCA), Irrigation Potential Created (IPC) and Irrigation Potential Utilized (IPU), and area irrigated by minor irrigation schemes (by season). State-wise data for 2017-18 only. Filters: indicator_code (1-3), state_code (1-34, 34 = All India), year (YYYY-YY), type_code, sub_type_code, sub_indicator_code, season_code.",
                "use_for": "Irrigation census, minor irrigation census, irrigation, irrigated area, land watered by canals, ponds, tanks, wells, tubewells, kharif/monsoon and rabi/winter season irrigation, ground water vs surface water irrigation, dugwell, flow and lift schemes, CCA, irrigation potential created/utilized, state-wise irrigation statistics"
            }
        },
        "workflow": [
            "1. list_datasets() - identify the relevant dataset",
            "2. get_indicators(dataset) - list available indicators",
            "3. get_metadata(dataset, indicator_code) - retrieve valid filter values. "
            "Look up state codes separately for each dataset by state name.",
            "4. get_data(dataset, filters) - fetch the data using filter values from step 3"
        ],
        "next_step": "get_indicators(dataset) to list available indicators for the chosen dataset."
    }

if __name__ == "__main__":

    # Startup banner with creator info
    log("\n" + "="*75)
    log("MoSPI MCP Server - Starting...")
    log("="*75)
    log("Serving Indian Government Statistical Data")
    log("Framework: FastMCP 3.3 with OpenTelemetry")
    log("Datasets: 33 (PLFS, CPI, IIP, ISP, ASI, NAS, WPI, ENERGY, AISHE, ASUSE, GENDER, NFHS, ENVSTATS, RBI, NSS77, NSS78, NSS76, NSS75E, NSS79, CPIALRL, HCES, TUS, UDISE, MNRE, NSS80, NSS73, NSS74, NSS71, NSS72, NSS72T, BMW, SPPI, IRRIGATION)")
    log("Server: http://localhost:8000/mcp")
    log("Telemetry: IP tracking + Input/Output capture enabled")
    log("="*75 + "\n")

    # Run with HTTP transport for remote access
    # For stdio (local MCP clients): mcp.run()
    # For HTTP (remote/web access): mcp.run(transport="http", port=8000)
    mcp.run(transport="http", host="0.0.0.0", port=8000, stateless_http=True)