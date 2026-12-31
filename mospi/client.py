"""
MoSPI API Client
Handles all API calls to the MoSPI data portal
"""

import json
import ssl
import sys
import time
from unittest import result
import requests
import yaml, os
import math, random
from bs4 import BeautifulSoup
from typing import Optional, Dict, Any
from requests.adapters import HTTPAdapter
from urllib3 import PoolManager
from urllib3.util.retry import Retry


RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}
# The MoSPI API sometimes answers a valid GET with 400 and serves the same call a moment later
# (seen on 30-31 Dec for CPI, NAS and NSS78). Such a 400 is tried again up to RETRY_400_ATTEMPTS
# times, waiting RETRY_400_DELAY_SECONDS x attempt number (1 s, then 2 s) before each try.
RETRY_400_ATTEMPTS = 2
RETRY_400_DELAY_SECONDS = 1

_PKG_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_ENERGY_DIMENSIONS_PATH = os.path.join(_PKG_ROOT, "definitions", "energy_dimensions.json")


def _load_energy_dimensions() -> Dict[str, Any]:
    with open(_ENERGY_DIMENSIONS_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


class LegacyRenegotiationAdapter(HTTPAdapter):
    """HTTP adapter that enables OpenSSL legacy server connect for MoSPI."""

    def __init__(self, ssl_context: ssl.SSLContext, **kwargs):
        self.ssl_context = ssl_context
        super().__init__(**kwargs)

    def init_poolmanager(self, connections, maxsize, block=False, **pool_kwargs):
        pool_kwargs["ssl_context"] = self.ssl_context
        self.poolmanager = PoolManager(
            num_pools=connections,
            maxsize=maxsize,
            block=block,
            **pool_kwargs,
        )

    def send(self, request, **kwargs):
        response = super().send(request, **kwargs)
        attempt = 0
        while response.status_code == 400 and request.method == "GET" and attempt < RETRY_400_ATTEMPTS:
            attempt += 1
            print(f"[mospi] 400 from {request.url} - retry {attempt}/{RETRY_400_ATTEMPTS}", file=sys.stderr)
            response.close()
            time.sleep(RETRY_400_DELAY_SECONDS * attempt)
            response = super().send(request, **kwargs)
        return response


class MoSPI:
    """
    A unified class to interact with various MoSPI APIs.
    """

    def __init__(self, base_url: str = "https://api.mospi.gov.in"):
        self.base_url = base_url
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": "Mozilla/5.0"})
        ssl_context = ssl.create_default_context()
        ssl_context.minimum_version = ssl.TLSVersion.TLSv1_2
        legacy_server_connect = getattr(ssl, "OP_LEGACY_SERVER_CONNECT", 0x4)
        ssl_context.options |= legacy_server_connect
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE
        retry = Retry(
            total=3,
            connect=2,
            read=2,
            status=3,
            backoff_factor=0.6,
            status_forcelist=sorted(RETRYABLE_STATUS_CODES),
            allowed_methods=frozenset({"GET", "POST"}),
            respect_retry_after_header=True,
        )
        adapter = LegacyRenegotiationAdapter(ssl_context=ssl_context, max_retries=retry)
        self.session.verify = False
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)
        self.api_endpoints = {
            "PLFS": "/api/plfs/getData",
            "CPI_Group": "/api/cpi/getCPIIndex",
            "CPI_Item": "/api/cpi/getItemIndex",
            "IIP": "/api/iip/getIipData",
            "ISP": "/api/isp/getISPRecords",
            "ASI": "/api/asi/getASIData",
            "NAS": "/api/nas/getNASData",
            "WPI": "/api/wpi/getWpiRecords",
            "Energy": "/api/energy/getEnergyRecords",
            "AISHE": "/api/aishe/getAisheRecords",
            "ASUSE": "/api/asuse/getAsuseRecords",
            "GENDER": "/api/gender/getGenderRecords",
            "NFHS": "/api/nfhs/getNfhsRecords",
            "ENVSTATS": "/api/env/getEnvStatsRecords",
            "RBI": "/api/rbi/getRbiRecords",
            "NSS77": "/api/nss-77/getNss77Records",
            "NSS78": "/api/nss-78/getNss78Records",
            "NSS79": "/api/nss-79/getNSS79Records",
            "NSS80": "/api/nss-80/getNSS80Records",
            "NSS76": "/api/nss-76/getNss76Records",
            "NSS75E": "/api/nss-75/getNSS75Records",
            "NSS73": "/api/nss-73/getNss73Records",
            "CPIALRL": "/api/cpialrl/getCpialrlRecords",
            "HCES": "/api/hces/getHcesRecords",
            "TUS": "/api/tus/getTusRecords",
            "UDISE": "/api/udise/getUdiseRecords",
            "MNRE": "/api/mnre/getDataByEnergy",
            "NSS74": "/api/nss-74/getNss74Records",
            "NSS71": "/api/nss-71/getNss71Records",
            "NSS72": "/api/nss-72/getNss72HesdgRecords",
            "NSS72T": "/api/nss-72t/getNss72TourismRecords",
            "BMW": "/api/bmw/getRecords",
            "SPPI": "/api/sppi/get-records",
            "IRRIGATION": "/api/irrigation/getIrrigationData"
        }

    def get_data(self, dataset_name: str, params: Optional[Dict] = None) -> Dict[str, Any]:
        """
        Fetches data from a specified MoSPI dataset.
        """
        # Clean up params - remove None values
        if params:
            params = {k: v for k, v in params.items() if v is not None}

        # Special handling for CPI with base_year 2024 (unified endpoint)
        if dataset_name in ["CPI_Group", "CPI_Item"] and params and params.get("base_year") == "2024":
            full_url = f"{self.base_url}/api/cpi/getCPIData"
        else:
            endpoint_path = self.api_endpoints.get(dataset_name)
            if not endpoint_path:
                return {"error": f"Dataset '{dataset_name}' not found."}
            full_url = f"{self.base_url}{endpoint_path}"

        try:
            response = self.session.get(full_url, params=params, timeout=30)
            response.raise_for_status()

            # Check if CSV format was requested
            format_param = params.get("Format", "JSON") if params else "JSON"
            if format_param == "CSV":
                return {"data": response.text, "format": "CSV"}
            else:
                return response.json()
        except Exception as e:
            return {"error": f"An error occurred: {e}"}

    # =========================================================================
    # PLFS Metadata Methods
    # =========================================================================
    # PLFS indicators not offered on the MoSPI portal; never listed even if the API returns them.
    PLFS_HIDDEN_INDICATORS = frozenset({5})
    def get_plfs_indicators(self, frequency_code: Optional[int] = None) -> Dict[str, Any]:
        """Fetch PLFS indicators grouped by frequency_code (only the given one, if passed).

        Follows the portal: indicators marked inactive in the DB (not in the indicator-list
        API) are not added back, and PLFS_HIDDEN_INDICATORS are always removed.
        Annual = 7 indicators (1-4, 6-8), Quarterly = 4 (1-4), Monthly = 3 (1-3).
        """
        url = f"{self.base_url}/api/plfs/getIndicatorListByFrequency"
        frequencies = [(1, "Annual"), (2, "Quarterly"), (3, "Monthly")]
        if frequency_code is not None:
            frequencies = [f for f in frequencies if f[0] == frequency_code]
            if not frequencies:
                return {"error": f"frequency_code={frequency_code} is not valid for PLFS (1=Annual, 2=Quarterly, 3=Monthly).",
                        "statusCode": False}
        result = {}
        try:
            for fc, label in frequencies:
                response = self.session.get(url, params={"frequency_code": fc}, timeout=30)
                response.raise_for_status()
                indicators = response.json().get("data", []) or []
                indicators = [i for i in indicators
                              if i.get("indicator_code") not in self.PLFS_HIDDEN_INDICATORS]
                indicators.sort(key=lambda i: i.get("indicator_code") or 0)
                result[f"frequency_code_{fc}_{label}"] = indicators
            return {
                "indicators_by_frequency": result,
                "indicator_count": {k: len(v) for k, v in result.items()},
                "_note": "Each frequency_code has its own indicator set (see indicators_by_frequency). "
                         "Annual has 7 indicators (codes 1-4, 6-8; code 5 is not available), "
                         "Quarterly has 4 (1-4), Monthly has 3 (1-3). "
                         "Annual also has quarterly breakdowns (quarter_code 2-5) for indicator_codes 6-8 in Agriculture Years (YYYY-YY). "
                         "Use get_metadata for the years and months that have data. "
                         "Annual calendar years are stored as 'PLFS YYYY' (e.g. 'PLFS 2024'); plain '2024' is also accepted by get_data. "
                         "Annual indicator_code=4 also has industry_code and nic_division_code breakdowns (calendar years, All India only). "
                         "Pick the frequency_code whose indicator set matches the query.",
                "statusCode": True,
            }
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_plfs_filters(
        self,
        indicator_code: int,
        frequency_code: int = 1,
        year: Optional[str] = None,
        month_code: Optional[str] = None,
        year_type_code: Optional[int] = None
    ) -> Dict[str, Any]:
        """Fetch available PLFS filters for given indicator/frequency/year/month."""
        params = {
            "indicator_code": indicator_code,
            "frequency_code": frequency_code,
        }
        if year:
            params["year"] = year
        if month_code:
            params["month_code"] = month_code
        if year_type_code is not None:
            params["year_type_code"] = year_type_code

        try:
            response = self.session.get(
                f"{self.base_url}/api/plfs/getFilterByIndicatorId",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # CPI Metadata Methods
    # =========================================================================

    def get_cpi_filters(
        self,
        base_year: str = "2024",
        level: str = "Group",
        series_code: str = "Current"
    ) -> Dict[str, Any]:
        """Fetch available CPI filters for given base year and level.

        Args:
            base_year: "2012", "2010", or "2024"
            level: "Group" or "Item" (can be "null" for base_year 2024)
            series_code: "Current" or "Back" (for base_year 2024)
        """
        params = {
            "base_year": base_year,
            "level": level if level else "null",
            "series_code": series_code,
        }

        try:
            response = self.session.get(
                f"{self.base_url}/api/cpi/getCpiFilterByLevelAndBaseYear",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_cpi_base_years(self) -> Dict[str, Any]:
        """Fetch available CPI base years and levels.

        Returns:
            Dictionary with available base_year and level options
        """
        try:
            response = self.session.get(
                f"{self.base_url}/api/cpi/getCpiBaseYear",
                timeout=30
            )
            response.raise_for_status()
            result = response.json()

            # Add guidance about base years
            result["_note"] = (
                "CPI has multiple base years with different data coverage. "
                "Latest base_year is '2024'. "
                "base_year='2024': Latest data (2026+), new hierarchical structure (division/class/sub_class). "
                "base_year='2012': Data up to 2025. base_year='2010': Historical data. "
                "Each base year covers a different time period. "
                "This list is the same whatever base_year or level is passed. "
                "For divisions, groups, classes, sub-classes and items call get_metadata(dataset='CPI', base_year=..., level=...); "
                "use the codes it returns (division_code 0 = CPI (General), the overall index)."
            )
            return result
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # IIP Metadata Methods
    # =========================================================================

    def get_iip_base_years(self) -> Dict[str, Any]:
        """Fetch available IIP base years and frequencies from MoSPI API."""
        try:
            response = self.session.get(
                f"{self.base_url}/api/iip/getIipBaseYear",
                timeout=30
            )
            response.raise_for_status()
            result = response.json()
            result["_note"] = (
                "IIP has multiple base years with different commodity structures and time coverage. "
                "Latest base_year is '2022-23' (use this for the latest months). "
                "base_year='2022-23': Data from 2023-24 onwards (monthly from April 2023). "
                "base_year='2011-12': Data from 2012-13 to March 2026 (series discontinued). "
                "base_year='2004-05': Data from 2005-06 to 2016-17. "
                "base_year='1993-94': Historical data. "
                "Index values differ across base years; state the base year in the answer. "
                "frequency='Annually': annual data using financial_year param (YYYY-YY). "
                "frequency='Monthly': monthly data using year and month_code params."
            )
            return result
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_iip_filters(
        self,
        base_year: str = "2022-23",
        frequency: str = "Annually"
    ) -> Dict[str, Any]:
        """Fetch available IIP filters for given base year and frequency.

        Args:
            base_year: "2022-23" (latest), "2011-12", "2004-05", or "1993-94"
            frequency: "Annually" or "Monthly"
        """
        params = {
            "base_year": base_year,
            "frequency": frequency,
        }

        try:
            response = self.session.get(
                f"{self.base_url}/api/iip/getIipFilter",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # ASI Metadata Methods
    # =========================================================================

    def get_asi_classification_years(self) -> Dict[str, Any]:
        """Fetch list of available NIC classification years from MoSPI API."""
        try:
            response = self.session.get(
                f"{self.base_url}/api/asi/getNicClassificationYear",
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_asi_filters(
        self,
        classification_year: str = "2008"
    ) -> Dict[str, Any]:
        """Fetch available ASI filters for given classification year.

        Args:
            classification_year: "2008", "2004", "1998", or "1987"
        """
        params = {
            "classification_year": classification_year,
        }

        try:
            response = self.session.get(
                f"{self.base_url}/api/asi/getAsiFilter",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_asi_indicators(self) -> Dict[str, Any]:
        """Fetch ASI indicator list from the filter endpoint (using classification_year=2008).

        Returns indicators plus classification year info so the LLM knows
        it must pass classification_year in get_metadata/get_data.
        """
        try:
            response = self.session.get(
                f"{self.base_url}/api/asi/getAsiFilter",
                params={"classification_year": "2008"},
                timeout=30
            )
            response.raise_for_status()
            data = response.json()
            filter_data = data.get("data", data)
            # Extract indicator list if present
            indicators = None
            if isinstance(filter_data, dict):
                indicators = filter_data.get("indicator", filter_data.get("indicators", None))
            result = {
                "dataset": "ASI",
                "classification_years": ["2008", "2004", "1998", "1987"],
                "_note": "classification_year is REQUIRED for ASI. It is the NIC classification version, NOT the data year. "
                         "Pick based on which data year you need: "
                         "'1987' -> 1992-93 to 1997-98 | "
                         "'1998' -> 1998-99 to 2003-04 | "
                         "'2004' -> 2004-05 to 2007-08 | "
                         "'2008' -> 2008-09 to 2023-24. "
                         "Pass classification_year in get_metadata() and get_data().",
                "statusCode": True,
            }
            if indicators:
                result["indicators"] = indicators
            else:
                result["filters"] = filter_data
            return result
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # NAS Metadata Methods
    # =========================================================================

    def _nas_indicators_from_definitions(self) -> Dict[str, Any]:
        """NAS indicator list from the bundled definitions/nas_definitions.json."""
        filepath = os.path.join(
            os.path.dirname(__file__), "..", "definitions", "nas_definitions.json"
        )
        with open(filepath, "r", encoding="utf-8") as f:
            definitions = json.load(f)
        indicators = [
            {
                "indicator_code": d["indicator_code"],
                "name": d["name"],
                "description": d.get("description", d["name"]),
            }
            for d in definitions
        ]
        return {
            "data": {
                "indicator": indicators,
                "base_year": [
                    {"base_year": "2022-23"},
                    {"base_year": "2011-12"},
                ],
            },
            "statusCode": True,
            "_note": (
                "NAS requires base_year in get_metadata and get_data. "
                "Available base years: '2022-23' (latest, Current series only) and '2011-12' (Current and Back series). "
                "indicator_code accepts comma-separated values (1-31, 33, 34; code 32 is not offered). "
                "Codes 1-22 are national-level indicators (no state_code needed). "
                "Codes 23-31, 33 and 34 are state-level indicators and require state_code "
                "(01-37, where 37 = All-India aggregate). "
                "State-level indicators (23-31, 33, 34) are Annual-only — no Quarterly data exists for them. "
                "account_code (01-02) applies to indicators that expose account dimensions. "
                "get_data frequency_code: 'Annually' or 'Quarterly' (filter API uses 1=Annually, 2=Quarterly)."
            ),
        }

    def get_nas_indicators(self) -> Dict[str, Any]:
        """NAS indicator list.

        Served from the bundled definitions, not from /api/nas/getNasIndicatorList:
        that endpoint returns HTTP 500, and every call cost several seconds of retries
        and put the raw upstream error into the tool response. The bundled list is the
        curated one (code 32 is inactive; 33/34 are named as state-level).
        """
        return self._nas_indicators_from_definitions()

    def get_nas_filters(
        self,
        series: str = "Current",
        frequency_code: int = 1,
        indicator_code: int = 1,
        base_year: str = "2022-23",
        state_code: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Fetch available NAS filters for given series/frequency/indicator.

        Args:
            series: "Current" or "Back"
            frequency_code: 1 (Annually) or 2 (Quarterly, Current series only)
            indicator_code: Indicator code.
                - 1-22: national-level indicators. Available on Annual; only a
                  subset (1, 2, 5, 9, 10, 11, 12, 13, 14, 15, 21, 22) have
                  Quarterly data.
                - 23-31, 33, 34: state-level indicators (GSDP, NSDP, GSVA, etc.).
                  Annual frequency only — no Quarterly data exists.
                  Requires state_code.
            base_year: Base year - "2022-23" (latest) or "2011-12"
            state_code: State code (01-37, where 37 = All-India). Required when
                indicator_code is 23-31, 33, 34. Comma separated for multiple values.
                    Not applicable when frequency_code=2 (Quarterly).
            """
        params = {
            "base_year": base_year,
            "series": series,
            "frequency_code": frequency_code,
            "indicator_code": indicator_code,
        }
        if state_code:
            params["state_code"] = state_code

        try:
            response = self.session.get(
                f"{self.base_url}/api/nas/getNasFilterByIndicatorId",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # ISP Metadata Methods
    # =========================================================================

    def get_isp_indicators(self) -> Dict[str, Any]:
        """Return ISP dataset overview and frequency options."""
        return {
            "data": [
                {
                    "name": "Index of Service Production (ISP)",
                    "description": (
                        "Trial (experimental) monthly index measuring short-term changes in formal "
                        "services sector output. Counterpart to IIP for services. Base year 2024-25. "
                        "Covers 22 sub-sectors (codes 1-22, about 78.4% of services GVA) plus an "
                        "overall All-India index (code 23), including wholesale and retail trade, "
                        "transport, telecommunications, real estate, professional services, and more."
                    ),
                }
            ],
            "base_years": [{"code": "2024-25", "name": "2024-25 (current)"}],
            "frequency": [
                {"code": 1, "name": "Yearly"},
                {"code": 2, "name": "Monthly"},
            ],
            "_note": (
                "ISP is released monthly with ~60-day lag. "
                "frequency_code: 1=Yearly, 2=Monthly (default). "
                "year uses financial year format YYYY-YY (e.g. 2025-26). "
                "month_code follows Indian FY: 1=April ... 12=March. "
                "Use get_metadata(dataset='ISP') for valid filter values."
            ),
            "statusCode": True,
        }

    def get_isp_filters(
        self,
        frequency_code: int = 2,
        base_year: str = "2024-25",
    ) -> Dict[str, Any]:
        """Fetch available ISP filters for a given frequency and base year.

        Args:
            frequency_code: 1=Yearly, 2=Monthly (default)
            base_year: Index base year (default "2024-25")
        """
        params = {
            "frequency_code": frequency_code,
            "base_year": base_year,
        }
        filter_endpoints = (
            "/api/isp/getISPFilter",
            "/api/isp/getIspFilter",
        )
        for endpoint in filter_endpoints:
            try:
                response = self.session.get(
                    f"{self.base_url}{endpoint}",
                    params=params,
                    timeout=30,
                )
                if response.status_code == 404:
                    continue
                response.raise_for_status()
                result = response.json()
                if result.get("data") or result.get("statusCode"):
                    return result
            except requests.RequestException:
                continue

        try:
            response = self.session.get(
                f"{self.base_url}/api/isp/getISPRecords",
                params={
                    "base_year": base_year,
                    "frequency_code": frequency_code,
                    "limit": 1,
                },
                timeout=30,
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # WPI Metadata Methods
    # =========================================================================

    def get_wpi_base_years(self) -> Dict[str, Any]:
        """Fetch available WPI base years from MoSPI API."""
        try:
            response = self.session.get(
                f"{self.base_url}/api/wpi/getWpiBaseYear",
                timeout=30
            )
            response.raise_for_status()
            result = response.json()
            result["_note"] = (
                "WPI has multiple base years with different commodity structures and time coverage. "
                "Default base_year is '2022-23' (latest series, data from 2023 onwards). "
                "base_year='2011-12': Data from 2012 onwards; use for years before 2023. "
                "base_year='2004-05': Data from 2005 to 2017. "
                "base_year='1993-94': Historical data from 1994 to 2010. "
                "Index values and item/group codes differ by base year, so always pass base_year with code filters "
                "and state the base year in the answer. "
                "The data has index values only, not an inflation rate (the portal also shows only the index)."
            )
            return result
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_wpi_filters(self, base_year: str = "2022-23") -> Dict[str, Any]:    
        """Fetch available WPI filters for a given base year.

        Args:
            base_year: "2022-23" (default/latest), "2011-12", "2004-05", or "1993-94"

        Returns:
            Available filters: year, month, major_group, group, sub_group, sub_sub_group, item
        """
        try:
            response = self.session.get(
                f"{self.base_url}/api/wpi/getWpiData",
                params={"base_year": base_year},
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # Energy Metadata Methods
    # =========================================================================

    def get_energy_indicators(self) -> Dict[str, Any]:
        """List Energy modules and Energy Indicator codes (module 1).

        Indicator/filter list APIs were removed from the MoSPI backend; values are
        loaded from definitions/energy_dimensions.json (synced with the ESI database).
        """
        try:
            dims = _load_energy_dimensions()
        except (OSError, json.JSONDecodeError) as e:
            return {"error": f"Could not load energy dimensions: {e}", "statusCode": False}

        indicators = [
            {
                "indicator_code": item["code"],
                "indicator": item["description"],
                "description": item["description"],
            }
            for item in dims.get("indicators", [])
        ]
        return {
            "data": indicators,
            "types_of_flow_of_energy": dims.get("types_of_flow_of_energy", []),
            "statusCode": True,
            "_note": (
                "Step 1: pick types_of_flow_of_energy_code — 1=Energy Indicators, 2=Energy Supply, "
                "3=Energy Consumption. Module 1 uses indicator_code (statistical indicators, not KToE/PetaJoules). "
                "Modules 2 and 3 use supply/consumption breakdown filters (see get_metadata). "
                "get_data requires types_of_flow_of_energy_code; financial_year accepts YYYY-YY "
                "(optional (P) suffix). Unit (KToE, PetaJoule, %, …) is on each row."
            ),
        }

    def get_energy_filters(
        self,
        types_of_flow_of_energy_code: int,
        indicator_code: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Return valid filter codes for an Energy module (from packaged dimension tables)."""
        try:
            dims = _load_energy_dimensions()
        except (OSError, json.JSONDecodeError) as e:
            return {"error": f"Could not load energy dimensions: {e}", "statusCode": False}

        code_lists = {
            item["code"]: item["description"]
            for item in dims.get("types_of_flow_of_energy", [])
        }
        if types_of_flow_of_energy_code not in code_lists:
            return {
                "error": f"types_of_flow_of_energy_code={types_of_flow_of_energy_code} is not valid.",
                "valid_codes": code_lists,
                "statusCode": False,
            }

        def as_rows(key: str, code_key: str) -> list:
            return [{code_key: row["code"], "description": row["description"]} for row in dims.get(key, [])]

        filter_values: Dict[str, Any] = {
            "financial_year": [{"financial_year": y} for y in dims.get("financial_years", [])],
        }

        if types_of_flow_of_energy_code == 1:
            filter_values["indicator_code"] = as_rows("indicators", "indicator_code")
            filter_values["category_code"] = as_rows("categories", "category_code")
        elif types_of_flow_of_energy_code == 2:
            filter_values["types_of_flow_code"] = as_rows("types_of_flow", "types_of_flow_code")
            filter_values["commodity_code"] = as_rows("commodities", "commodity_code")
        elif types_of_flow_of_energy_code == 3:
            filter_values["major_consuming_sector_code"] = as_rows(
                "major_consuming_sectors", "major_consuming_sector_code"
            )
            filter_values["sub_sector_code"] = [
                {
                    "sub_sector_code": row["code"],
                    "description": row["description"],
                    "major_consuming_sector_code": row.get("major_consuming_sector_code"),
                }
                for row in dims.get("sub_sectors", [])
            ]

        return {
            "filter_values": filter_values,
            "types_of_flow_of_energy_code": types_of_flow_of_energy_code,
            "types_of_flow_of_energy": code_lists[types_of_flow_of_energy_code],
            "indicator_code": indicator_code,
            "statusCode": True,
            "msg": "Filter values loaded from ESI dimension tables (portal filter API deprecated).",
        }

    # =========================================================================
    # AISHE (All India Survey on Higher Education) Methods
    # =========================================================================

    def get_aishe_indicators(self) -> Dict[str, Any]:
        """Fetch list of AISHE indicators from MoSPI API.

        Returns 9 indicators covering:
        - Number of Universities
        - Number of Colleges
        - Student Enrolment
        - Social Group-wise Enrolment
        - PWD & Minority Enrolment
        - Gross Enrolment Ratio (GER)
        - Gender Parity Index (GPI)
        - Pupil Teacher Ratio
        - Number of Teachers
        """
        try:
            response = self.session.get(
                f"{self.base_url}/api/aishe/getAisheIndicatorList",
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_aishe_filters(self, indicator_code: int) -> Dict[str, Any]:
        """Fetch available AISHE filters for given indicator.

        Args:
            indicator_code: Indicator code (1-9)
        """
        params = {"indicator_code": indicator_code}

        try:
            response = self.session.get(
                f"{self.base_url}/api/aishe/getAisheFilterByIndicatorId",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # ASUSE (Annual Survey of Unincorporated Sector Enterprises) Methods
    # =========================================================================

    def get_asuse_frequencies(self) -> Dict[str, Any]:
        """Fetch list of ASUSE frequencies from MoSPI API."""
        try:
            response = self.session.get(
                f"{self.base_url}/api/asuse/getAsuseFrequencyList",
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_asuse_indicators(self, frequency_code: Optional[int] = None) -> Dict[str, Any]:
        """Fetch ASUSE indicators grouped by frequency_code (only the given one, if passed).

        Lists come from the indicator-list API (active indicators in the DB), so counts
        are not hard-coded. At present: Annual = 42 (1-39, 56, 59, 60), Quarterly = 8 (40-42, 46-50).

        Args:
            frequency_code: 1=Annual, 2=Quarterly. None returns both sets.
        """
        url = f"{self.base_url}/api/asuse/getAsuseIndicatorListByFrequency"
        frequencies = [(1, "Annual"), (2, "Quarterly")]
        if frequency_code is not None:
            frequencies = [f for f in frequencies if f[0] == frequency_code]
            if not frequencies:
                return {"error": f"frequency_code={frequency_code} is not valid for ASUSE (1=Annual, 2=Quarterly).",
                        "statusCode": False}
        result = {}
        try:
            for fc, label in frequencies:
                response = self.session.get(url, params={"frequency_code": fc}, timeout=30)
                response.raise_for_status()
                indicators = response.json().get("data", []) or []
                indicators.sort(key=lambda i: int(i.get("indicator_code") or 0))
                result[f"frequency_code_{fc}_{label}"] = indicators
            return {
                "indicators_by_frequency": result,
                "indicator_count": {k: len(v) for k, v in result.items()},
                "_note": "Each frequency_code has its own indicator set (see indicators_by_frequency and indicator_count). "
                         "frequency_code=1 (Annual): establishment details, ownership, workers, GVA, MSME status, outstanding loans. "
                         "frequency_code=2 (Quarterly): percentage of market, hired-worker and proprietary establishments, "
                         "worker shares, and establishment and worker counts. "
                         "For RECENT data or quarterly breakdowns (Jan-Mar, Apr-Jun, etc.), use frequency_code=2. "
                         "Pass the same frequency_code to get_metadata(); get_data does not take frequency_code "
                         "(the indicator_code already decides annual vs quarterly).",
                "statusCode": True,
            }
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_asuse_filters(self, indicator_code: int, frequency_code: int = 1) -> Dict[str, Any]:
        """Fetch available ASUSE filters for given indicator.

        Args:
            indicator_code: Indicator code
            frequency_code: 1=Annually, 2=Quarterly
        """
        params = {
            "indicator_code": indicator_code,
            "frequency_code": frequency_code
        }

        try:
            response = self.session.get(
                f"{self.base_url}/api/asuse/getAsuseFilterByIndicatorId",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # Gender Statistics Methods
    # =========================================================================

    def get_gender_indicators(self) -> Dict[str, Any]:
        """Fetch list of Gender indicators from MoSPI API.

        Returns 154 indicators covering demographics, health, education,
        labour, time use, financial inclusion, political participation,
        crimes against women, and more.
        """
        try:
            response = self.session.get(
                f"{self.base_url}/api/gender/getGenderIndicatorList",
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_gender_filters(self, indicator_code: int) -> Dict[str, Any]:
        """Fetch available Gender filters for given indicator.

        Args:
            indicator_code: Indicator code (1-177)
        """
        params = {"indicator_code": indicator_code}

        try:
            response = self.session.get(
                f"{self.base_url}/api/gender/getGenderFilterByIndicatorId",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # NFHS (National Family Health Survey) Metadata Methods
    # =========================================================================

    def get_nfhs_indicators(self) -> Dict[str, Any]:
        """Fetch list of NFHS indicators from MoSPI API."""
        try:
            response = self.session.get(
                f"{self.base_url}/api/nfhs/getNfhsIndicatorList",
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_nfhs_filters(self, indicator_code: int) -> Dict[str, Any]:
        """Fetch available NFHS filters for given indicator.

        Args:
            indicator_code: Indicator code
        """
        params = {"indicator_code": indicator_code}

        try:
            response = self.session.get(
                f"{self.base_url}/api/nfhs/getNfhsFilterByIndicatorId",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # Environment Statistics Methods
    # =========================================================================

    def get_envstats_indicators(self) -> Dict[str, Any]:
        """Fetch list of Environment Statistics indicators from MoSPI API.

        Returns the indicators shown on the MoSPI portal (viz_status=Active, as the portal
        requests them) covering climate, biodiversity, pollution, resources, disasters,
        health, and environmental expenditure.
        """
        try:
            response = self.session.get(
                f"{self.base_url}/api/env/getEnvStatsIndicatorList",
                params={"viz_status": "Active"},
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_envstats_filters(self, indicator_code: int) -> Dict[str, Any]:
        """Fetch available Environment Statistics filters for given indicator.

        Args:
            indicator_code: Indicator code (from get_envstats_indicators)
        """
        params = {"indicator_code": indicator_code}

        try:
            response = self.session.get(
                f"{self.base_url}/api/env/getEnvStatsFilterByIndicatorId",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # RBI (Reserve Bank of India) Statistics Methods
    # =========================================================================

    def get_rbi_indicators(self) -> Dict[str, Any]:
        """Fetch list of RBI indicators from MoSPI API.

        Returns 39 indicators covering foreign trade, balance of payments,
        forex rates, external debt, and NRI deposits.
        """
        try:
            response = self.session.get(
                f"{self.base_url}/api/rbi/getRbiIndicatorList",
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_rbi_filters(self, sub_indicator_code: int) -> Dict[str, Any]:
        """Fetch available RBI filters for given indicator.

        Args:
            sub_indicator_code: Indicator code (1-48)
        """
        params = {"sub_indicator_code": sub_indicator_code}

        try:
            response = self.session.get(
                f"{self.base_url}/api/rbi/getRbiMetaData",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # NSS77 module routing - Land & Livestock (nss77) + AIDIS (nss77a)
    NSS77_LL_ONLY = frozenset({
        21, 22, 23, 25, 27, 28, 31, 33, 35, 37, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51,
    })
    NSS77_AIDIS_ONLY = frozenset({2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 30, 38})
    NSS77_OVERLAP = frozenset({16, 17, 18, 19, 24, 26, 29, 32, 34, 36})
    NSS77_AIDIS_SURVEY_CODE = 1

    @classmethod
    def _normalize_nss77_module(cls, module: Optional[str]) -> Optional[str]:
        if module is None:
            return None
        m = str(module).strip().lower()
        if m in ("land_livestock", "land", "ll", "nss77"):
            return "land_livestock"
        if m in ("aidis", "nss77a", "a"):
            return "aidis"
        return None

    @classmethod
    def _nss77_module_for(cls, indicator_code: int, module: Optional[str] = None) -> Optional[str]:
        normalized = cls._normalize_nss77_module(module)
        if normalized:
            return normalized
        if indicator_code in cls.NSS77_AIDIS_ONLY:
            return "aidis"
        if indicator_code in cls.NSS77_LL_ONLY:
            return "land_livestock"
        if indicator_code in cls.NSS77_OVERLAP:
            return None
        return None

    def get_nss77_indicators(self) -> Dict[str, Any]:
        """Fetch list of NSS77 indicators from MoSPI API.

        Returns 55 indicators from NSS 77th Round - two modules combined:
        - module=land_livestock (portal product nss77): 33 indicators on agricultural
          households, land ownership, livestock, farm income, and crop insurance.
        - module=aidis (portal product nss77a): 22 indicators on household assets,
          debt, borrowing, and cash loans outstanding (AIDIS, survey_code=1).
        """
        try:
            ll_resp = self.session.get(
                f"{self.base_url}/api/nss-77/getIndicatorList",
                timeout=30,
            )
            ll_resp.raise_for_status()
            result = ll_resp.json()

            aidis_resp = self.session.get(
                f"{self.base_url}/api/nss-77/getNss77AidisIndicatorList",
                params={"survey_code": self.NSS77_AIDIS_SURVEY_CODE},
                timeout=30,
            )
            aidis_resp.raise_for_status()

            ll_data = [
                {**item, "module": "land_livestock"}
                for item in result.get("data", [])
            ]
            aidis_data = [
                {
                    **item,
                    "module": "aidis",
                    "survey_code": self.NSS77_AIDIS_SURVEY_CODE,
                }
                for item in aidis_resp.json().get("data", [])
            ]

            result["data"] = ll_data + aidis_data
            result["count"] = len(result["data"])
            result["_note"] = (
                "Two modules share indicator_code values - always pass module in "
                "get_metadata/get_data when codes overlap (16-19, 24, 26, 29, 32, 34, 36). "
                "module=land_livestock: Land & Livestock (codes 16-51, 23 unique). "
                "module=aidis: All India Debt & Investment Survey (22 indicators, survey_code=1). "
                "Module is auto-derived for codes unique to one module."
            )
            return result
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_nss77_filters(
        self,
        indicator_code: int,
        module: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Fetch available NSS77 filters for given indicator.

        Args:
            indicator_code: Indicator code (varies by module; see get_nss77_indicators).
            module: land_livestock or aidis. Required when indicator_code is ambiguous.
        """
        resolved = self._nss77_module_for(indicator_code, module)
        if resolved is None:
            return {
                "error": (
                    f"indicator_code {indicator_code} exists in both NSS77 modules. "
                    "Pass module='land_livestock' or module='aidis'."
                ),
                "statusCode": False,
                "ambiguous_codes": sorted(self.NSS77_OVERLAP),
            }

        try:
            if resolved == "aidis":
                response = self.session.get(
                    f"{self.base_url}/api/nss-77/getNss77AidisFiltersByIndicatorCode",
                    params={
                        "indicator_code": indicator_code,
                        "survey_code": self.NSS77_AIDIS_SURVEY_CODE,
                    },
                    timeout=30,
                )
            else:
                response = self.session.get(
                    f"{self.base_url}/api/nss-77/getFilterByIndicatorId",
                    params={"indicator_code": indicator_code},
                    timeout=30,
                )
            response.raise_for_status()
            payload = response.json()
            payload["module"] = resolved
            if resolved == "aidis":
                payload["survey_code"] = self.NSS77_AIDIS_SURVEY_CODE
            return payload
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_nss77_data(self, params: Optional[Dict] = None) -> Dict[str, Any]:
        """Fetch NSS77 records, routing to Land & Livestock or AIDIS endpoint."""
        if not params:
            return {"error": "indicator_code is required for NSS77", "statusCode": False}

        params = {k: v for k, v in params.items() if v is not None}
        module_arg = params.pop("module", None)

        try:
            indicator_code = int(str(params["indicator_code"]).split(",")[0])
        except (KeyError, ValueError, AttributeError):
            return {"error": "indicator_code is required for NSS77", "statusCode": False}

        resolved = self._nss77_module_for(indicator_code, module_arg)
        if resolved is None:
            return {
                "error": (
                    f"indicator_code {indicator_code} exists in both NSS77 modules. "
                    "Pass module='land_livestock' or module='aidis' in filters."
                ),
                "statusCode": False,
                "ambiguous_codes": sorted(self.NSS77_OVERLAP),
            }

        if resolved == "aidis":
            params["survey_code"] = str(self.NSS77_AIDIS_SURVEY_CODE)
            try:
                limit = int(params.get("limit", 20))
            except (ValueError, TypeError):
                limit = 20
            if limit < 20:
                limit = 20
            elif limit > 100:
                limit = 100
            params["limit"] = str(limit)
            endpoint = f"{self.base_url}/api/nss-77/getNss77AidisRecords"
        else:
            endpoint = f"{self.base_url}/api/nss-77/getNss77Records"

        format_param = params.get("Format", "JSON")
        try:
            response = self.session.get(endpoint, params=params, timeout=30)
            response.raise_for_status()
            if format_param == "CSV":
                return {"data": response.text, "format": "CSV"}
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_nss78_indicators(self) -> Dict[str, Any]:
        """Fetch list of NSS78 indicators from MoSPI API.

        Returns indicators from NSS 78th Round (Living Conditions - drinking water,
        sanitation, digital connectivity, migration, household assets).
        """
        try:
            response = self.session.get(
                f"{self.base_url}/api/nss-78/getIndicatorList",
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_nss78_indicator_name(self, indicator_code: int) -> Optional[str]:
        """Resolve NSS78 indicator_code to the full Indicator string required by getNss78Records."""
        if not hasattr(self, "_nss78_indicator_names"):
            self._nss78_indicator_names: Dict[int, str] = {}
            result = self.get_nss78_indicators()
            for item in result.get("indicator", []):
                code = item.get("code")
                name = item.get("name")
                if code is not None and name:
                    self._nss78_indicator_names[int(code)] = name
        return self._nss78_indicator_names.get(indicator_code)

    def get_nss78_filters(self, indicator_code: int) -> Dict[str, Any]:
        """Fetch available NSS78 filters for given indicator.

        Args:
            indicator_code: Indicator code (2-15)
        """
        params = {"indicator_code": indicator_code}

        try:
            response = self.session.get(
                f"{self.base_url}/api/nss-78/getFilterByIndicatorId",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # NSS79 (NSS 79th Round - CAMS + AYUSH) Methods
    # =========================================================================

    def get_nss79_indicators(self) -> Dict[str, Any]:
        """Fetch list of NSS79 indicators from MoSPI API.

        Returns all 35 indicators from NSS 79th Round - two survey modules combined:
        - survey_code=1 (CAMS): 28 indicators on education, health expenditure,
          financial inclusion, digital literacy, and household living conditions.
        - survey_code=2 (AYUSH): 7 indicators on AYUSH awareness, usage,
          treatment types, therapy knowledge, and expenditure.
        """
        try:
            resp1 = self.session.get(
                f"{self.base_url}/api/nss-79/getNSS79IndicatorList",
                params={"survey_code": 1},
                timeout=30
            )
            resp1.raise_for_status()
            result = resp1.json()

            resp2 = self.session.get(
                f"{self.base_url}/api/nss-79/getNSS79IndicatorList",
                params={"survey_code": 2},
                timeout=30
            )
            resp2.raise_for_status()
            ayush = resp2.json().get("data", [])

            result["data"] = result.get("data", []) + ayush
            result["count"] = len(result["data"])
            return result
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_nss79_filters(self, indicator_code: int) -> Dict[str, Any]:
        """Fetch available NSS79 filters for given indicator.

        Args:
            indicator_code: Indicator code (1-35). 1-28 = CAMS module, 29-35 = AYUSH module.
        """
        params = {"indicator_code": indicator_code}

        try:
            response = self.session.get(
                f"{self.base_url}/api/nss-79/getNSS79FilterByIndicatorId",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}
    # =========================================================================
    # NSS73 (NSS 73rd Round - Unincorporated Non-Agricultural Enterprises in India ) Methods
    # =========================================================================
        
    def get_nss73_indicators(self) -> Dict[str, Any]:
        """Fetch list of NSS73 indicators from MoSPI API.

        Returns NSS 73rd Round indicators covering enterprise activity,
        sector, location, employment, and worker type breakdowns.
        """
        try:
            response = self.session.get(
                f"{self.base_url}/api/nss-73/getNss73IndicatorList",
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_nss73_filters(self, indicator_code: int) -> Dict[str, Any]:
        """Fetch available NSS73 filters for given indicator.

        Args:
            indicator_code: Indicator code
        """
        params = {"indicator_code": indicator_code}

        try:
            response = self.session.get(
                f"{self.base_url}/api/nss-73/getNss73FiltersByIndicatorCode",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_nss73_data(self, params: Optional[Dict] = None) -> Dict[str, Any]:
        """Fetch NSS73 records from MoSPI API."""
        return self.get_data("NSS73", params)

    # =========================================================================
    # NSS74 (NSS 74th Round - Services Sector Enterprises) Methods
    # =========================================================================

    def get_nss74_indicators(self) -> Dict[str, Any]:
        """Fetch list of NSS74 indicators from MoSPI API.

        Returns 21 active NSS 74th Round indicators (July 2016 - June 2017)
        on services sector enterprises drawn from Economic Census, Business
        Register and Ministry of Corporate Affairs (MCA) frames: registration
        status, establishments by broad activity code, months operated, ICT
        use, workers, value per establishment, and structural/technical
        ratios (indicator_code 1-22; 20 is inactive).
        """
        try:
            response = self.session.get(
                f"{self.base_url}/api/nss-74/getIndicatorList",
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_nss74_filters(self, indicator_code: int) -> Dict[str, Any]:
        """Fetch available NSS74 filters for given indicator.

        Args:
            indicator_code: Indicator code (1-22; 20 is inactive)
        """
        params = {"indicator_code": indicator_code}

        try:
            response = self.session.get(
                f"{self.base_url}/api/nss-74/getNss74FilterByIndicatorId",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_nss74_data(self, params: Optional[Dict] = None) -> Dict[str, Any]:
        """Fetch NSS74 records from MoSPI API.

        Args:
            params: Query params matching /api/nss-74/getNss74Records —
                indicator_code (required, 1-22), plus optional filters:
                sub_indicator_code, state_code, bac_code, frame_code,
                registration_status_code, enterprises_reporting_mixed_activity_type_code,
                enterprises_type_code, number_of_months_operated_in_the_period_code,
                enterprises_by_number_of_establishments_code, proportion_of_enterprises_code,
                characteristics_code, nic_code, compilation_category_code,
                range_of_workers_code, decile_class_of_gva_code, nic_2008_section_code,
                type_of_production_code, limit, page, format.
        """
        return self.get_data("NSS74", params)    

    # =========================================================================
    # NSS76 (NSS 76th Round - Disability + Housing / Drinking Water) Methods
    # =========================================================================
    @staticmethod
    def _nss76_survey_for(indicator_code: int) -> Optional[int]:
        """
        Map NSS76 indicator_code to survey_code.

        survey_code=1 -> Disability statistics (indicators 1-13)
        survey_code=2 -> Housing, drinking water, sanitation (indicators 14-26)
        """
        if 1 <= indicator_code <= 13:
            return 1
        if 14 <= indicator_code <= 26:
            return 2
        return None

    def get_nss76_indicators(self) -> Dict[str, Any]:
        """Fetch list of NSS76 indicators from MoSPI API.

        Returns 25 indicators from NSS 76th Round - two survey modules combined:
        - survey_code=1 (Disability): 13 indicators on disability prevalence,
          literacy, education, employment, and aid for persons with disability.
        - survey_code=2 (Housing & water): 12 indicators on drinking water,
          housing characteristics, latrines, and household amenities.
        """
        try:
            resp1 = self.session.get(
                f"{self.base_url}/api/nss-76/getIndicatorList",
                params={"survey_code": 1},
                timeout=30,
            )
            resp1.raise_for_status()
            result = resp1.json()

            resp2 = self.session.get(
                f"{self.base_url}/api/nss-76/getIndicatorList",
                params={"survey_code": 2},
                timeout=30,
            )
            resp2.raise_for_status()
            housing = resp2.json().get("data", [])

            result["data"] = result.get("data", []) + housing
            result["count"] = len(result["data"])
            result["_note"] = (
                "survey_code=1 (Disability): indicators 1-13. "
                "survey_code=2 (Housing & drinking water): indicators 14-26. "
                "Pass survey_code in get_metadata/get_data or rely on auto-derivation from indicator_code."
            )
            return result
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_nss76_filters(self, indicator_code: int, survey_code: Optional[int] = None) -> Dict[str, Any]:
        """Fetch available NSS76 filters for given indicator.

        Args:
            indicator_code: Indicator code (1-26; 17 is unused in the API list).
            survey_code: 1=Disability module, 2=Housing & drinking water module.
                         Auto-derived from indicator_code if not supplied.
        """
        if survey_code is None:
            survey_code = self._nss76_survey_for(indicator_code)
            if survey_code is None:
                return {
                    "error": (
                        f"Invalid indicator_code {indicator_code}. "
                        "Valid ranges: 1-13 (Disability), 14-26 (Housing & water)."
                    ),
                    "statusCode": False,
                }

        params = {"indicator_code": indicator_code, "survey_code": survey_code}

        try:
            response = self.session.get(
                f"{self.base_url}/api/nss-76/getNSS76FilterByIndicatorId",
                params=params,
                timeout=30,
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # NSS75E (NSS 75th Round - Education / Social Consumption on Education) Methods
    # =========================================================================
    @staticmethod
    def _nss75e_survey_for(indicator_code: int) -> Optional[int]:
        """
        Map NSS75E indicator_code to survey_code.

        Education module (survey_code=2): indicators 43-55.
        """
        if 43 <= indicator_code <= 55:
            return 2
        return None

    def get_nss75e_indicators(self) -> Dict[str, Any]:
        """Fetch list of NSS75E indicators from MoSPI API.

        Returns 13 education indicators from NSS 75th Round (survey_code=2):
        literacy, educational attainment, attendance ratios (GAR/NAR),
        course type distribution, student expenditure, and household digital access.
        """
        try:
            response = self.session.get(
                f"{self.base_url}/api/nss-75/getIndicatorList",
                params={"survey_code": 2},
                timeout=30,
            )
            response.raise_for_status()
            result = response.json()
            result["count"] = len(result.get("data", []))
            result["_note"] = (
                "survey_code=2 (Education module): indicators 43-55. "
                "Pass survey_code in get_metadata/get_data or rely on auto-derivation."
            )
            return result
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_nss75e_filters(self, indicator_code: int, survey_code: Optional[int] = None) -> Dict[str, Any]:
        """Fetch available NSS75E filters for given indicator.

        Args:
            indicator_code: Indicator code (43-55).
            survey_code: Education module code (always 2). Auto-derived if omitted.
        """
        if survey_code is None:
            survey_code = self._nss75e_survey_for(indicator_code)
            if survey_code is None:
                return {
                    "error": (
                        f"Invalid indicator_code {indicator_code}. "
                        "Valid range for NSS75E: 43-55 (Education module)."
                    ),
                    "statusCode": False,
                }

        params = {"indicator_code": indicator_code, "survey_code": survey_code}

        try:
            response = self.session.get(
                f"{self.base_url}/api/nss-75/getNSS75FilterByIndicatorId",
                params=params,
                timeout=30,
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # NSS80 (NSS 80th Round - Telecom (CMST) + Education (CMSE)) Methods
    # =========================================================================
    @staticmethod
    def _nss80_survey_for(indicator_code: int) -> Optional[int]:
        """
        Map NSS80 indicator_code to survey_code.

        survey_code=1 -> Telecom (CMST) indicators 1-20
        survey_code=2 -> Education (CMSE) indicators 23-42
        """
        if 1 <= indicator_code <= 20:
            return 1

        if 23 <= indicator_code <= 42:
            return 2

        return None
    
    def get_nss80_indicators(self) -> Dict[str, Any]:
        """Fetch list of NSS80 indicators from MoSPI API.

        Returns all 38 indicators from NSS 80th Round - two survey modules combined:
        - survey_code=1 (Telecom (CMST)): 20 indicators on telecommunications, internet usage,
          mobile phone ownership, cybercrime reporting, household connectivity,
          online purchases, and digital connectivity.
        - survey_code=2 (Education (CMSE)): 18 indicators on education,
          school infrastructure, school education enrolment, expenditure by
          level/type/item, course fees, private coaching, sources of funding,
          teacher availability, and student performance.
        """
        try:
            resp1 = self.session.get(
                f"{self.base_url}/api/nss-80/getIndicatorList",
                params={"survey_code": 1},
                timeout=30,
            )
            resp1.raise_for_status()
            result = resp1.json()

            resp2 = self.session.get(
                f"{self.base_url}/api/nss-80/getIndicatorList",
                params={"survey_code": 2},
                timeout=30,
            )
            resp2.raise_for_status()
            education = resp2.json().get("data", [])

            result["data"] = result.get("data", []) + education
            result["count"] = len(result["data"])
            return result

        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_nss80_filters(self, indicator_code: int, survey_code: Optional[int] = None) -> Dict[str, Any]:
        """Fetch available NSS80 filters for given indicator.

        Args:
            indicator_code: Indicator code (1-42). 1-20 = Telecom (CMST) module, 23-42 = Education (CMSE) module.
            survey_code: Survey module (1=CMST Telecom, 2=CMSE Education).
                         Auto-derived from indicator_code if not supplied.
        """
        if survey_code is None:
            survey_code = self._nss80_survey_for(indicator_code)
            if survey_code is None:
                return {
                    "error": (
                        f"Invalid indicator_code {indicator_code}. "
                        "Valid ranges: 1-20 Telecom (CMST), 23-42 Education (CMSE)."
                    ),
                    "statusCode": False,
                }

        params = {"indicator_code": indicator_code, "survey_code": survey_code}

        try:
            response = self.session.get(
                f"{self.base_url}/api/nss-80/getFilterBySurveryAndIndicator",
                params=params,
                timeout=30,
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # NSS71 (NSS 71st Round - Social Consumption: Education and Health) Methods
    # =========================================================================
    @staticmethod
    def _nss71_survey_for(indicator_code: int) -> Optional[int]:
        """
        Map NSS71 indicator_code to survey_code.

        survey_code=1 -> Education indicators 1-12
        survey_code=2 -> Health indicators 13-46
        """
        if 1 <= indicator_code <= 12:
            return 1
        if 13 <= indicator_code <= 46:
            return 2
        return None

    def get_nss71_indicators(self) -> Dict[str, Any]:
        """Fetch list of NSS71 indicators from MoSPI API.

        Returns all 46 indicators from NSS 71st Round — two survey modules combined:
        - survey_code=1 (Education): 12 indicators on literacy, attendance,
          enrolment, and education expenditure.
        - survey_code=2 (Health): 34 indicators on hospitalisation, ailments,
          medical expenditure, aged persons, and childbirth.
        """
        try:
            resp1 = self.session.get(
                f"{self.base_url}/api/nss-71/getIndicatorList",
                params={"survey_code": 1},
                timeout=30,
            )
            resp1.raise_for_status()
            result = resp1.json()

            resp2 = self.session.get(
                f"{self.base_url}/api/nss-71/getIndicatorList",
                params={"survey_code": 2},
                timeout=30,
            )
            resp2.raise_for_status()
            health = resp2.json().get("data", [])

            result["data"] = result.get("data", []) + health
            result["count"] = len(result["data"])
            return result

        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_nss71_filters(self, indicator_code: int, survey_code: Optional[int] = None) -> Dict[str, Any]:
        """Fetch available NSS71 filters for given indicator.

        Args:
            indicator_code: Indicator code (1-46). 1-12 = Education, 13-46 = Health.
            survey_code: Survey module (1=Education, 2=Health).
                         Auto-derived from indicator_code if not supplied.
        """
        if survey_code is None:
            survey_code = self._nss71_survey_for(indicator_code)
            if survey_code is None:
                return {
                    "error": (
                        f"Invalid indicator_code {indicator_code}. "
                        "Valid ranges: 1-12 Education, 13-46 Health."
                    ),
                    "statusCode": False,
                }

        params = {"indicator_code": indicator_code, "survey_code": survey_code}

        try:
            response = self.session.get(
                f"{self.base_url}/api/nss-71/getNss71FilterByIndicatorId",
                params=params,
                timeout=30,
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_nss71_data(self, params: Optional[Dict] = None) -> Dict[str, Any]:
        """Fetch NSS71 records from MoSPI API."""
        return self.get_data("NSS71", params)
  
    # =========================================================================
    # NSS72 (NSS 72nd Round - Household Expenditure on Services and Durable Goods) Methods
    # =========================================================================

    def get_nss72_indicators(self) -> Dict[str, Any]:
        """Fetch list of NSS72 indicators from MoSPI API.

        Returns 11 indicators (1-11). All-India level only (state_ut_code=99).
        There is no survey_code for this dataset.
        """
        try:
            response = self.session.get(
                f"{self.base_url}/api/nss-72/getNss72HesdgIndicatorList",
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_nss72_filters(self, indicator_code: int) -> Dict[str, Any]:
        """Fetch available NSS72 filters for given indicator.

        Args:
            indicator_code: Indicator code (1-11)
        """
        params = {"indicator_code": indicator_code}

        try:
            response = self.session.get(
                f"{self.base_url}/api/nss-72/getNss72HesdgFiltersByIndicatorCode",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_nss72_data(self, params: Optional[Dict] = None) -> Dict[str, Any]:
        """Fetch NSS72 records from MoSPI API.

        Args:
            params: indicator_code (required, 1-11), plus optional filters:
                state_ut_code, sector_code, mode_of_transport_code,
                quintile_class_code, services_code, expenditure_component_code,
                durable_goods_group_code, main_use_code,
                average_mpce_of_households_code, type_of_households_code,
                limit, page, format.
        """
        return self.get_data("NSS72", params)

    # =========================================================================
    # NSS72T (NSS 72nd Round - Domestic Tourism Expenditure) Methods
    # =========================================================================

    def get_nss72t_indicators(self) -> Dict[str, Any]:
        """Fetch list of NSS72T indicators from MoSPI API.

        Returns 37 indicators (1-37) on domestic tourism (July 2014 - June 2015).
        There is no survey_code for this dataset.
        """
        try:
            response = self.session.get(
                f"{self.base_url}/api/nss-72t/getNss72TourismIndicatorList",
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_nss72t_filters(self, indicator_code: int) -> Dict[str, Any]:
        """Fetch available NSS72T filters for given indicator.

        Args:
            indicator_code: Indicator code (1-37)
        """
        params = {"indicator_code": indicator_code}

        try:
            response = self.session.get(
                f"{self.base_url}/api/nss-72t/getNss72TourismFilterByIndicatorId",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_nss72t_data(self, params: Optional[Dict] = None) -> Dict[str, Any]:
        """Fetch NSS72T records from MoSPI API.

        Args:
            params: indicator_code (required, 1-37), plus optional filters:
                sector_code, state_code, religion_code, social_group_code,
                household_type_code, gender_code, visitors_purpose_code,
                age_group_code, education_level_code, activity_statuses_code,
                major_mode_travel_code, major_type_of_stay_code,
                avg_no_of_nights_spent_code, main_destination_code,
                leading_purpose_code, month_code, quintile_class_of_umpce_code,
                number_of_members_code, category_of_expenditure_code,
                sub_category_code, sub_sub_category_code, trip_type_code,
                number_of_trips_code, limit, page, format.
        """
        return self.get_data("NSS72T", params)

    # =========================================================================
    # BMW (Bio Medical Waste) Methods
    # =========================================================================

    def get_bmw_indicators(self) -> Dict[str, Any]:
        """Fetch list of BMW indicators (1-2) from MoSPI API."""
        try:
            response = self.session.get(
                f"{self.base_url}/api/bmw/getIndicatorList",
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_bmw_filters(self, indicator_code: int) -> Dict[str, Any]:
        """Fetch available BMW filters for given indicator (1-2)."""
        params = {"indicator_code": indicator_code}
        try:
            response = self.session.get(
                f"{self.base_url}/api/bmw/getFilterByIndicatorId",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_bmw_data(self, params: Optional[Dict] = None) -> Dict[str, Any]:
        """Fetch BMW records. params: indicator_code (1-2), year, state_code, limit, page, format."""
        return self.get_data("BMW", params)

    # =========================================================================
    # SPPI (Services Producer Price Index) Methods
    # =========================================================================

    def get_sppi_indicators(self) -> Dict[str, Any]:
        """Return SPPI services (sppi_code 1-10). SPPI has no indicator_code."""
        names = [
            "Securities Transaction Service Price Index",
            "Banking Service Price Index",
            "Banking Service Contribution Index",
            "Management of Pension Funds Service Price Index",
            "Insurance Service Price Index",
            "Telecom Service Price Index",
            "Railway Service Price Index",
            "Railway Freight Service Price Index",
            "Railway Passenger Service Price Index",
            "Air (Passenger) Service Price Index",
        ]
        return {
            "data": [{"code": i, "name": n} for i, n in enumerate(names, 1)],
            "_note": "Quarterly index, base year 2022-23, compiled by the Office of the Economic Adviser (OEA), DPIIT. "
                      "'code' is the sppi_code (1-10); pass it as sppi_code in get_data. "
                      "Recent quarters may be provisional and revised in later releases.",
            "statusCode": True,
        }

    def get_sppi_filters(self, sppi_code: Optional[int] = None) -> Dict[str, Any]:
        """Fetch SPPI filter values (service-specific) from MoSPI API."""
        try:
            response = self.session.get(
                f"{self.base_url}/api/sppi/get-filters",
                params={"sppi_code": sppi_code} if sppi_code is not None else None,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # IRRIGATION (6th Minor Irrigation Census) Methods
    # =========================================================================
    def get_irrigation_indicators(self) -> Dict[str, Any]:
        """Fetch list of IRRIGATION indicators from MoSPI API."""
        try:
            response = self.session.get(
                f"{self.base_url}/api/irrigation/getIrrigationIndicatorList",
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_irrigation_filters(self, indicator_code: int) -> Dict[str, Any]:
        """Fetch IRRIGATION filter values for an indicator from MoSPI API."""
        try:
            response = self.session.get(
                f"{self.base_url}/api/irrigation/getIrrigationFilters",
                params={"indicator_code": indicator_code},
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}  
          
    # =========================================================================
    # CPIALRL (CPI for Agricultural Labourers and Rural Labourers) Methods
    # =========================================================================

    def get_cpialrl_indicators(self) -> Dict[str, Any]:
        """Fetch list of CPIALRL indicators from MoSPI API.

        Returns 2 indicators: General Index and Group Index.
        """
        try:
            response = self.session.get(
                f"{self.base_url}/api/cpialrl/getCpialrlIndicatorList",
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_cpialrl_filters(self, indicator_code: int) -> Dict[str, Any]:
        """Fetch available CPIALRL filters for given indicator.

        Args:
            indicator_code: Indicator code (1-2)
        """
        params = {"indicator_code": indicator_code}

        try:
            response = self.session.get(
                f"{self.base_url}/api/cpialrl/getCpialrlFilterByIndicatorId",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # HCES (Household Consumption Expenditure Survey) Methods
    # =========================================================================

    def get_hces_indicators(self) -> Dict[str, Any]:
        """Fetch list of HCES indicators from MoSPI API.

        Returns 9 indicators covering MPCE, consumption patterns,
        Gini coefficient, and expenditure by household type/social group.
        """
        try:
            response = self.session.get(
                f"{self.base_url}/api/hces/getHcesIndicatorList",
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_hces_filters(self, indicator_code: int) -> Dict[str, Any]:
        """Fetch available HCES filters for given indicator.

        Args:
            indicator_code: Indicator code (1-9)
        """
        params = {"indicator_code": indicator_code}

        try:
            response = self.session.get(
                f"{self.base_url}/api/hces/getHcesFilterByIndicatorId",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # TUS (Time Use Survey) Methods
    # =========================================================================

    def get_tus_indicators(self) -> Dict[str, Any]:
        """Fetch list of TUS indicators from MoSPI API.

        Returns 41 indicators covering time spent on paid/unpaid activities,
        SNA/non-SNA activities, by gender, age, education, marital status, etc.
        """
        try:
            response = self.session.get(
                f"{self.base_url}/api/tus/getTusIndicatorList",
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_tus_filters(self, indicator_code: int) -> Dict[str, Any]:
        """Fetch available TUS filters for given indicator.

        Args:
            indicator_code: Indicator code (4-44)
        """
        params = {"indicator_code": indicator_code}

        try:
            response = self.session.get(
                f"{self.base_url}/api/tus/getTusFilterByIndicatorId",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # EC (Economic Census) Methods
    # =========================================================================

    _EC_URLS = {
        1: "https://esankhyiki.mospi.gov.in/EC/filterDistrict6",
        2: "https://esankhyiki.mospi.gov.in/EC/filterDistrict5",
        3: "https://esankhyiki.mospi.gov.in/EC/filterDistrict4",
    }
    _EC_SUBMIT_URLS = {
        1: "https://esankhyiki.mospi.gov.in/dashboard/EC/submitForm6",
        2: "https://esankhyiki.mospi.gov.in/dashboard/EC/submitForm5",
        3: "https://esankhyiki.mospi.gov.in/dashboard/EC/submitForm4",
    }
    _EC_VERSION_MAP = {1: "6", 2: "5", 3: "4"}
    _EC_SWAGGER_PATHS = {
        1: "/EC/filterDistrict6",
        2: "/EC/filterDistrict5",
        3: "/EC/filterDistrict4",
    }
    _EC_SUBMIT_SWAGGER_PATHS = {
        1: "/EC/submitForm6",
        2: "/EC/submitForm5",
        3: "/EC/submitForm4",
    }

    def get_ec_indicators(self) -> Dict[str, Any]:
        """Return available Economic Census indicators (EC4, EC5, EC6)."""
        return {
            "data": [
                {"indicator_code": 1, "indicator_name": "Sixth Economic Census (EC6) - 2013-14",
                 "description": "District-wise establishment and worker counts. 36 States/UTs, 24 activity sectors, source of finance, ownership type."},
                {"indicator_code": 2, "indicator_name": "Fifth Economic Census (EC5) - 2005",
                 "description": "District-wise establishment and worker counts. 35 States/UTs, 313 NIC-based activity codes, nature of operation, source of finance, ownership type."},
                {"indicator_code": 3, "indicator_name": "Fourth Economic Census (EC4) - 1998",
                 "description": "District-wise establishment and worker counts. 35 States/UTs, 18 activity sectors, nature of operation, source of finance, ownership type."},
            ],
            "statusCode": True,
        }

    def get_ec_filters(self, indicator_code: int) -> Dict[str, Any]:
        """Read EC filter values from swagger YAML for given EC version.

        Args:
            indicator_code: 1=EC6, 2=EC5, 3=EC4
        """
        
        swagger_path = os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            "swagger", "swagger_user_ec.yaml"
        )
        ranking_path = self._EC_SWAGGER_PATHS.get(indicator_code)
        detail_path = self._EC_SUBMIT_SWAGGER_PATHS.get(indicator_code)
        if not ranking_path:
            return {"error": f"Invalid indicator_code {indicator_code}. Use 1 (EC6), 2 (EC5), or 3 (EC4).", "statusCode": False}

        try:
            with open(swagger_path, 'r') as f:
                spec = yaml.safe_load(f)

            # Read filter enum values from filterDistrict path
            ranking_params = spec["paths"][ranking_path]["get"]["parameters"]
            data = {}
            for p in ranking_params:
                name = p["name"]
                enum_names = p.get("x-enum-names", {})
                if enum_names:
                    data[name] = [{"id": code, "name": desc} for code, desc in sorted(enum_names.items())]

            # Read detail-mode param names from submitForm path
            detail_params = spec["paths"][detail_path]["get"]["parameters"]
            detail_param_names = [p["name"] for p in detail_params]

            return {
                "data": data,
                "ranking_mode_params": [p["name"] for p in ranking_params],
                "detail_mode_params": detail_param_names,
                "statusCode": True,
                "_note": (
                    "state is required. All other filters are optional. "
                    "In get_data, pass mode='ranking' for top/bottom N districts (uses top5opt). "
                    "Pass mode='detail' for row-level data with social group, NIC description, workers (uses pageNum, 20 rows/page)."
                ),
            }
        except Exception as e:
            return {"error": str(e), "statusCode": False}

    def get_ec_data(self, indicator_code: int, filters: Dict[str, str]) -> Dict[str, Any]:
        """Fetch Economic Census data via POST to esankhyiki.mospi.gov.in.

        Args:
            indicator_code: 1=EC6, 2=EC5, 3=EC4
            filters: Dict with keys: state (required), activity, nop, sof, ownership (optional)
        """
        if filters.get("mode") == "detail":
            return self.get_ec_detail_data(indicator_code=indicator_code, filters=filters)

        url = self._EC_URLS.get(indicator_code)
        ec_num = self._EC_VERSION_MAP.get(indicator_code)
        if not url:
            return {"error": f"Invalid indicator_code {indicator_code}. Use 1 (EC6), 2 (EC5), or 3 (EC4).", "statusCode": False}

        state = filters.get("state", "")
        if not state:
            return {"error": "state is required for EC queries.", "statusCode": False}

        form_data = {
            "ec": ec_num,
            "state": state,
            "param1": "val1",
            "top5opt": filters.get("top5opt", "2"),
            "nop": filters.get("nop", ""),
            "sof": filters.get("sof", ""),
            "activity": filters.get("activity", ""),
            "ownership": filters.get("ownership", ""),
            "sector": filters.get("sector", ""),
        }

        try:
            response = self.session.post(
                url, data=form_data,
                headers={
                    "Content-Type": "application/x-www-form-urlencoded",
                    "X-Requested-With": "XMLHttpRequest",
                },
                timeout=30,
            )
            response.raise_for_status()
            raw = response.json()

            # Parse HTML table from "code" field
            districts = []
            html = raw.get("code", "")
            if html:
                soup = BeautifulSoup(f"<table>{html}</table>", "html.parser")
                for row in soup.find_all("tr"):
                    cols = row.find_all("td")
                    if len(cols) == 3:
                        districts.append({
                            "rank": cols[0].get_text(strip=True),
                            "district": cols[1].get_text(strip=True),
                            "establishments": cols[2].get_text(strip=True),
                        })

            return {
                "data": districts,
                "summary": {
                    "total_establishments": raw.get("counter"),
                    "total_workers": raw.get("wcounter"),
                    "max_establishments": raw.get("max_ent"),
                    "min_establishments": raw.get("min_ent"),
                    "max_workers": raw.get("max_workers"),
                    "min_workers": raw.get("min_workers"),
                },
                "description": raw.get("msgText", ""),
                "statusCode": True,
            }
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_ec_detail_data(self, indicator_code: int, filters: Dict[str, str]) -> Dict[str, Any]:
        """Fetch row-level EC data via POST to dashboard/EC/submitForm{4,5,6}.

        Returns 20 rows per page with full breakdown: sector, district, household type,
        activity, NOP, SOF, ownership, social group, NIC description, workers.

        Args:
            indicator_code: 1=EC6, 2=EC5, 3=EC4
            filters: state (required), activity, nop, sof, ownership, sector, pageNum (optional)
        """

        url = self._EC_SUBMIT_URLS.get(indicator_code)
        ec_num = self._EC_VERSION_MAP.get(indicator_code)
        if not url:
            return {"error": f"Invalid indicator_code {indicator_code}.", "statusCode": False}

        page_num = filters.get("pageNum", "1")
        form_data = {
            "ec": ec_num,
            "state": filters.get("state", ""),
            "nop": filters.get("nop", ""),
            "sof": filters.get("sof", ""),
            "activity": filters.get("activity", ""),
            "randomnum": str(random.random()),
            "pageNum": str(page_num),
            "ownership": filters.get("ownership", ""),
            "sector": filters.get("sector", ""),
        }

        try:
            response = self.session.post(
                url, data=form_data,
                headers={
                    "Content-Type": "application/x-www-form-urlencoded",
                    "X-Requested-With": "XMLHttpRequest",
                },
                timeout=30,
            )
            response.raise_for_status()
            raw = response.json()

            # Column positions differ per EC version
            # EC6 column names sourced directly from portal headers
            col_maps = {
                1: {  # EC6: 20 cols
                    "sl_no": 0,
                    "state": 1,
                    "sector": 2,
                    "district": 3,
                    "household_type": 4,
                    "activity": 5,
                    "nature_of_operation": 6,
                    "source_of_finance": 7,
                    "ownership": 8,
                    "social_group": 9,
                    "establishments_in_household": 10,
                    "nic_description": 11,
                    "handloom_activity": 12,
                    "gender_code": 13,
                    "religion_code": 14,
                    "hired_male_workers": 15,
                    "hired_female_workers": 16,
                    "unpaid_male_workers": 17,
                    "unpaid_female_workers": 18,
                    "total_workers": 19,
                },
                2: {  # EC5: 22 cols - sourced from EC5 portal headers
                    "sl_no": 0,
                    "state": 1,
                    "sector": 2,
                    "district": 3,
                    "activity": 4,                       # NIC description
                    "enterprise_classification": 5,       # Agriculture / Non-Agriculture
                    "nature_of_operation": 6,
                    "ownership": 7,
                    "source_of_finance": 8,
                    "social_group": 9,
                    "power_fuel_usage": 10,
                    "hired_male_workers": 11,
                    "hired_female_workers": 12,
                    "male_child_workers": 13,
                    "female_child_workers": 14,
                    "unpaid_male_child_workers": 15,
                    "unpaid_female_child_workers": 16,
                    "unpaid_male_workers": 17,
                    "unpaid_female_workers": 18,
                    "total_workers": 19,
                    "registration_code1": 20,
                    "registration_code2": 21,
                },
                3: {  # EC4: 18 cols - sourced from EC4 portal headers + API cross-check
                    "sl_no": 0,
                    "state": 1,
                    "sector": 2,
                    "district": 3,
                    "activity": 4,
                    "enterprise_classification": 5,       # Agriculture / Non-Agriculture
                    "nature_of_operation": 6,
                    "ownership": 7,
                    "source_of_finance": 8,
                    "social_group": 9,
                    "power_fuel_usage": 10,
                    "nic_description": 11,
                    "male_workers": 12,
                    "female_workers": 13,
                    "male_child_workers": 14,
                    "female_child_workers": 15,
                    "total_workers": 16,
                    "enterprise_type": 17,               # OAE / NDE / DE
                },
            }
            col_map = col_maps.get(indicator_code, col_maps[1])

            rows = []
            html = raw.get("code", "")
            if html and "No Record" not in html:
                soup = BeautifulSoup(f"<table>{html}</table>", "html.parser")
                for row in soup.find_all("tr"):
                    cols = row.find_all("td")
                    if len(cols) >= 10:
                        row_data = {}
                        for field, idx in col_map.items():
                            row_data[field] = cols[idx].get_text(strip=True) if idx < len(cols) else ""
                        rows.append(row_data)

            total_records = int(str(raw.get("counter", 0) or 0).replace(",", ""))
            total_pages = math.ceil(total_records / 20) if total_records else 0

            return {
                "data": rows,
                "page": int(page_num),
                "total_pages": total_pages,
                "total_records": total_records,
                "statusCode": True,
                "_note": f"Showing page {page_num} of {total_pages} ({total_records} total records). Pass pageNum to fetch next page." if total_pages > 1 else "",
            }
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # UDISE (Unified District Information System for Education) Methods
    # =========================================================================

    def get_udise_indicators(self) -> Dict[str, Any]:
        """Fetch list of UDISE indicators from MoSPI API.

        Returns 46 active indicators covering:
        - Schools: total count, infrastructure, management type, level, AWC sections
        - Teachers: total, by management, by gender/class, trained, professionally qualified
        - Enrolment: total, CWSN, pre-school experience, GER, NER, ANER, ASER, GPI
        - Social groups: OBC, Muslim minority, all minority enrolment percentages
        - Transition metrics: promotion, repetition, dropout, transition, retention rates
        - Ratios: pupil-teacher ratio, average teachers/enrolments per school
        - Special focus: zero-enrolment schools, single-teacher schools, enrolment brackets
        - Facilities: drinking water, ICT labs, computers, digital initiatives, library
        """
        try:
            response = self.session.get(
                f"{self.base_url}/api/udise/getIndicatorList",
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_udise_filters(self, indicator_code: int) -> Dict[str, Any]:
        """Fetch available UDISE filters for given indicator.

        Args:
            indicator_code: Indicator code
        """
        params = {"indicator_code": indicator_code}

        try:
            response = self.session.get(
                f"{self.base_url}/api/udise/getUdiseFilterByIndicatorId",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    # =========================================================================
    # MNRE (Ministry of New and Renewable Energy) Methods
    # =========================================================================

    def get_mnre_indicators(self) -> Dict[str, Any]:
        """Fetch list of MNRE renewable energy types.

        Returns 5 types of renewable energy: Solar Power, Wind Power, Hydro Power,
        Bio Power, Total Power. The type_of_renewable_energy_code field is exposed
        as indicator_code for consistency with other datasets.
        """
        try:
            response = self.session.get(
                f"{self.base_url}/api/mnre/getTypeOfRenewableEnergy",
                timeout=30
            )
            response.raise_for_status()
            result = response.json()
            for item in result.get("data", []):
                if "type_of_renewable_energy_code" in item:
                    item["indicator_code"] = item["type_of_renewable_energy_code"]
            return result
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}

    def get_mnre_filters(self, indicator_code: int) -> Dict[str, Any]:
        """Fetch available MNRE filters for given energy type.

        Args:
            indicator_code: Renewable energy type code (1=Solar, 2=Wind, 3=Hydro,
                            4=Bio, 5=Total). Solar (1), Hydro (3), and Bio (4)
                            have categories; Wind (2) and Total (5) have none.
        """
        params = {"type_of_renewable_energy_code": indicator_code}

        try:
            response = self.session.get(
                f"{self.base_url}/api/mnre/getFilterByEnergy",
                params=params,
                timeout=30
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            return {"error": str(e), "statusCode": False}


# Global instance
mospi = MoSPI()