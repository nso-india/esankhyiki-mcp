# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
## [Unreleased]

### Fixed
- NAS: base_year 2011-12 is hidden for now (like EC). It is not listed, and get_metadata/get_data return an error for it. To show it again, empty `NAS_HIDDEN_BASE_YEARS`. The NAS health-check test now uses base_year 2022-23, and the NAS comma-separated test uses year 2025-26 (quarterly 2026-27 GDP Growth Rate, code 22, returns 400 from the API on 31 Dec; code 21 works). Changed `mospi_server.py` and `tests/test_mcp_server.py`.
- CPI health-check test: base_year 2012 get_metadata (series Current) returned 400 from the API again and again on 31 Dec, so the test now uses base_year 2024, the default base year (limit 10, the minimum for 2024). Changed `tests/test_mcp_server.py`.
- All datasets: the MoSPI API sometimes answers a valid request with 400 and works on the next try (seen on 30-31 Dec for CPI, NAS and NSS78). The client now tries such a 400 up to 2 more times (after 1 s, then 2 s), for every endpoint; the number of tries is `RETRY_400_ATTEMPTS`. A request that is really wrong still returns the 400, 3 s later. Changed `mospi/client.py`.
- CPIALRL (N-05): the source stores 0.00 where it has no index for a series, with inflation 0 (checked live on 29 Dec: base year 2019, `index_al` for Delhi in every month, in the General and all Group indices; `index_rl` for Delhi and all other states have values). An agent reported it as an index of 0 and 0% inflation. `get_data` now shows any index of 0 and its inflation as null and lists the state and series in `empty_values_note`. Nothing is hard-coded (no state list). Changed `mospi_server.py`.
- All datasets (O-14): a wrong filter value (e.g. PLFS `year=1999`, `state_code=999`) returned `statusCode: true`, "No Data Found" and the same generic checklist as a real data gap, so an agent could not tell a wrong code from missing data. When the API returns no rows, `get_data` now checks each filter value against the get_metadata list for the same dataset and indicator (cached; no extra call when data is found). A value not in the list returns an error with `statusCode: false`, `invalid_values` and `valid_values`. If all checked values are valid, "No Data Found" stays and `filter_check` says the combination has no data. Filters whose values get_metadata does not list (e.g. PLFS monthly `state_code`) are named as not checked, and a comma-separated `indicator_code` is not checked. Nothing is hard-coded. Changed `mospi_server.py`.
- PLFS: the docs said quarterly data runs from 2018 for all quarterly indicators, but the quarterly years differ by indicator. Checked live on 28 Dec: indicator 1 (LFPR) has 2018-2026 (9315 rows), while indicators 2, 3 and 4 have only 2025 and 2026 (e.g. indicator 3 `year=2024` returns no data). get_metadata lists the right years for each indicator. The PLFS DB backup of 16 Dec still had 2018-2024 for indicators 2-4, so the DB/API team must confirm whether those years were removed on purpose. The swagger and `parameter_notes` now point to get_metadata (`data_coverage`) for the quarterly years instead of naming them, and say that quarterly years before 2025, where present, are Urban only. Changed `swagger_user_plfs.yaml` (v1.0.16) and `mospi_server.py`.
- `mospi_server.py`: the last `mcp.run(...)` line had lost its indentation and was outside `if __name__ == "__main__":`, so importing the module (e.g. in tests) started the server. It is indented again.
- NAS (N-01): the docs said state_code 37 is the All-India aggregate, but the state-level indicators (23-31, 33, 34) return no data for 37; there is no All-India row. The get_metadata docstring and the swagger `state_code` text now say so and point to the national indicators 1-22 for All-India figures. Rows whose price values are all empty in the DB (e.g. 2025-26 GSDP for 15 of 30 states, and about 10 rows a year for GSVA/NSVA, 29/30) are now removed from get_data and listed in `empty_rows_note` (not reported as zero), and `totalRecords` is corrected. The DB `state` table has 37 = All-India, but no state-level fact row uses it; the state list must come from the filter API (API fix). Changed `mospi_server.py` and `swagger_user_nas.yaml` (v1.0.15).
- CPI (O-10): base year 2024 data rows show a group by its COICOP code ('01.1' = Food), but get_metadata lists it by id (group_code 1), so `group_code='01.1'` was rejected. `group_code=1` was sent to the API as `division_code=1`, because the API had no group filter then, and returned the whole Food and beverages division (2409 rows for 2026 instead of 2090 for Food). The API now filters by `group_code` (the get_metadata id, comma-separated allowed; checked live on 28 Dec), so `get_data` sends `group_code` as given and maps a COICOP code to the id. The mapping is read from the group rows of the data API and cached, not hard-coded. `group_code_note`, the get_metadata `parameter_notes` and the swagger now give one CFPI recipe: group_code=1 (code '01.1', group 'Food'), and the group value is the row whose class is null. Changed `mospi_server.py` and `swagger_user_cpi.yaml` (v1.0.13).
- WPI (O-09): the WPI note said the data is owned by another department and not to calculate inflation, but did not say where the official rate is, so 'What is WPI inflation?' got no answer. The get_data note and the get_metadata text now say the official WPI inflation rate is published by the Office of the Economic Adviser (OEA), DPIIT, at https://eaindustry.nic.in, and tell the agent to refer the user there. The server still returns index values only and does not calculate inflation. Changed `mospi_server.py`.
- ASI, CPI, IIP, WPI, ISP (N-09): get_indicators said "get_metadata(dataset, indicator_code)", but these datasets take no indicator_code in get_metadata (ASI needs classification_year; CPI, IIP, WPI and ISP need base_year and their own parameters). Each now gets its own next_step. Changed `mospi_server.py`.
- NSS78 (N-07): an unknown indicator_code error said "valid codes (2-15)" (hard-coded); it now points to get_indicators, which lists the codes that have data (code 1 has no data in the DB). Changed `mospi_server.py`.
- GENDER (N-06): the swagger listed `indicator_code` as 154 indicator names (default "Trend in Population"), but the API takes the numeric code; it is now an integer that points to get_indicators. This also removes the long name list from every GENDER get_metadata reply. The `year` pattern accepted only YYYY-YY, but most GENDER years are YYYY (e.g. 2011); it now accepts both. Changed `swagger_user_gender.yaml` (v1.0.13).
- RBI: the swagger named the month and quarter filters `month` and `quarter`, but the API ignores those names and returned all months/quarters (e.g. 66 rows for 2025 instead of 11 for June). The API names are `month_code` and `quarter_code`; the swagger now uses them and `get_data` maps the old names. This also fixes `latest_available_period` (O-21), which said "December 2025" although forex data ends in June 2025. Changed `swagger_user_rbi.yaml` (v1.0.1) and `mospi_server.py`.
- NAS (N-02): a text `frequency_code` not spelled exactly as in the swagger (`Annual`, `annually`, `Quarter`) gave HTTP 500 from the API after several retries. `get_data` now maps it to the swagger value (`Annually` / `Quarterly`, read from `swagger_user_nas.yaml`) and says so in `value_normalized_note`; a value that matches none (e.g. `Monthly`) returns an error with the valid values without calling the API. Numeric `1` / `2` are sent unchanged, as the API accepts them. Other datasets can be added in `SWAGGER_ENUM_NORMALIZE`. Retries in `client.py` were not changed. Changed `mospi_server.py`.
- Tool schema (O-15): `dataset` now has an enum (from `VALID_DATASETS`); `base_year` lists its values per dataset, and `frequency` (IIP) and `classification_year` (ASI) have enums, all read from the swagger YAMLs, so new values need no code change (a swagger that cannot be read is skipped, so the server still starts). MNRE, SPPI and `limit` notes moved from the `user_query` text to the `filters` text of get_data. `Format`, `type`, `level`, `series`, `base_year`, `frequency` and `classification_year` that a tool does not use are now described as not used; they are kept so existing calls do not fail. Changed `mospi_server.py`.
- NSS73 (O-23): the working-hours filter was documented as `gva_per_worker_code`, but the API ignores that name and returned all rows (2430 instead of 486 for "8 or more hours"). The API name is `normal_working_hours_in_a_day_code`; the swagger now uses it, and `get_data` maps `gva_per_worker_code` and `normal_working_hours_code` to it. `gender_code`, `worker_codes_code` and the working-hours filter are now typed as comma-separated strings (they were integer). Changed `swagger_user_nss73.yaml` (v1.0.2) and `mospi_server.py`.
- NSS77 (O-28): `expenditure_receipt_code` and `expenses_receipt_code` (correct spelling) are now accepted and sent to the API as `expenditure_recipt_code` / `expenses_recipt_code`. Changed `mospi_server.py` and `swagger_user_nss77.yaml` (v1.0.15).
- NSS77 (O-28): the API now uses `land_possessed_household_code` (was misspelled `land_possessed_hosehold_code`). The old name is now ignored by the API, so the size-class filter returned all rows. The swagger uses the new name, and `get_data` maps the old name to it. Changed `mospi_server.py` and `swagger_user_nss77.yaml` (v1.0.14).
- RBI (O-21): description said "155 currencies"; the DB has 130. The description no longer hard-codes the indicator count, the currency count or the last forex month; it points to get_indicators and get_metadata. The DB label is now also 130, so the `name` in `rbi_definitions.json` matches the portal. Changed `mospi_server.py` and `rbi_definitions.json`.
- RBI (O-21): when a query returns no data (e.g. forex reserves for 2026), the reply now gives `latest_available_period` (e.g. "June 2025") instead of the generic filter checklist. The latest year and month are read from the RBI metadata, so nothing is hard-coded and new data is picked up without a code change. Stray spaces in RBI labels (indicator 47 " Foreign Exchange Reserve Monthly") are trimmed in get_indicators and get_data, and in the indicator 47 definition. Changed `mospi_server.py` and `rbi_definitions.json`.
- CPI (O-11): description said "600+ items" (old structure). Now describes base year 2024: 12 divisions, 358 items. Changed `mospi_server.py`.
- ENVSTATS (O-26): typo "Districsts" fixed in the indicator 104 definition. Changed `envstats_definitions.json`.
- NSS78 (O-22): indicator 9 was defined as "Household Assets", but it is about buying/building a new house after 31.03.2014. Definitions 2-15 rewritten and names match the portal. Changed `nss78_definitions.json`, `mospi_server.py` and `client.py`.
- NSS73 (O-23): filter docs now list 4=All, 5=Electricity (indicator 1 only) and activity codes 49-50 (indicators 3-6). Changed `swagger_user_nss73.yaml` and `mospi_server.py`.
- NSS76, NSS80 (O-18): indicator ranges corrected (NSS76: 1-16, 18-26; NSS80: 1-20, 23-25, 28-42), and NSS76 no longer promises employment/flood indicators. Changed `mospi_server.py`, `client.py` and both swaggers.

### Changed
- ENERGY aligned with the 2026 ESI API and database (`energy_db_backup_2026-12-18`): `types_of_flow_of_energy_code` (1=Indicators, 2=Supply, 3=Consumption) replaces `use_of_energy_balance_code` and KToE/PetaJoules indicator codes. `swagger_user_energy.yaml` (v1.0.11 -> v1.1.0), `definitions/energy_definitions.json`, new `definitions/energy_dimensions.json`, `get_energy_indicators` / `get_energy_filters` in `client.py`, ENERGY branches in `mospi_server.py`, and ENERGY health-check params in `tests/test_mcp_server.py`. Legacy filter names are mapped in `get_data` where possible (`year` / e-Sankhyiki `financial_year_code` -> `financial_year`, old commodity/sector codes).

### Fixed
- NSS73 (O-19): the indicator 6 (GVA per Enterprise) definition called GVA "net wealth". It now follows the NSS 73rd round report: GVA = total receipts minus operating and distributive expenses; it is gross (depreciation not deducted) and a yearly flow, not wealth. Only `definitions/nss73_definitions.json` changed.
- GENDER (O-19): the indicators 166 and 167 definitions called the Class XII results "Secondary Examination". The definitions now say "Higher Secondary Examination (Class XII)". The `name` is kept as on the portal. The label itself comes from the DB and needs a DB fix. Only `definitions/gender_definitions.json` changed.
- PLFS (O-07): the LFPR definition in `definitions/plfs_definitions.json` described the workforce (persons who worked) instead of the labour force. It now opens with the official MoSPI PLFS definition (percentage of persons in labour force, i.e. working or seeking or available for work, in the population): labour force = employed + unemployed (persons working or seeking/available for work), LFPR = labour force / population x 100, in usual status (ps+ss, 365 days) and CWS (7 days; 1 hour of work = employed, 1 hour of seeking/availability without work = unemployed).
- NAS (O-04): a comma-separated `indicator_code` (e.g. `'21,22'`) gave HTTP 500 from the API, although the docs said it was allowed. `get_data` now calls the API once per code and merges the rows (`SPLIT_MULTI_VALUE_PARAMS` in `mospi_server.py`; other datasets can be added there). If some codes fail, they are listed in `indicator_code_errors`. `swagger_user_nas.yaml` (v1.0.13 -> v1.0.14) and the NAS notes say so.
- PLFS (O-06): annual Agriculture Year queries (e.g. `year='2023-24'`) returned "No Data Found", because the API uses Calendar Year when `year_type_code` is not sent. `year='all'` also returned only the calendar years. `get_data` now sends `year_type_code` from the year format (`2023-24` -> 1, `2024` / `PLFS 2024` -> 2). For `year='all'`, both year types are returned.
- PLFS swagger (v1.0.14 -> v1.0.15): `year_type_code` text explains the above. Filter texts for indicator 4 breakdowns, `nco_division_code` and monthly `year_type_code` corrected to match the DB.
- ENVSTATS: `get_indicators` listed 126 indicators, but the MoSPI portal shows only the ones with `viz_status=Active` (98 now; e.g. 5 and 13 are not shown). `get_envstats_indicators` in `client.py` now asks for `viz_status=Active` like the portal, and `get_metadata` / `get_data` return a "not available" error for other indicator codes (the list is read from the API, not hard-coded). The "126 indicators" texts were removed.
- ENVSTATS (F-41, O-03): a state query returned all states instead of the asked state. The swagger used wrong filter names (`state` instead of `state_code`, etc.). `swagger_user_envstats.yaml` (v1.0.0 -> v1.0.1) now uses the names the MoSPI portal sends (`get_metadata` name + `_code`, e.g. `state_code`, `wetland_area_type_code`), and `get_data` also accepts the names without `_code`.

### Removed
- EC (Economic Census) temporarily disabled. Total datasets: 34 -> 33.
### Fixed
- Definitions files are now read as UTF-8 (`load_definitions` and the NSS77 AIDIS file), so characters like ’ are no longer garbled on Windows ("employerâ€™s").
- PLFS/ASUSE: `get_metadata` without `frequency_code` silently returned the Annual filters. It now returns an error asking for `frequency_code`, and the `get_indicators` `next_step` says to pass the same `frequency_code` to `get_metadata`.
- WPI (F-17): the API and the portal give WPI as index values only, but the dataset was described as tracking inflation, and `list_datasets` said 22 groups (the data has 29). The WPI description, `get_metadata` notes and the `client.py` note now say the data is index-only, not inflation. Group counts are no longer hard-coded; get_metadata lists them.
- NAS (F-36): indicator definitions repeated the indicator name. `definitions/nas_definitions.json` now defines each indicator: GVA at basic prices, GDP at market prices (GVA + net taxes on products), how NDP, GNI, GNDI and saving are derived, and that growth rates (21, 22, 26-28) are year-on-year in per cent, with constant_price = real and current_price = nominal growth (quarterly growth compares with the same quarter of the previous year).
- CPI (F-29): `get_indicators(CPI)` returns only base years, levels and series and ignores `base_year`/`level`, but this was not documented. The `get_indicators` docstring and the CPI `_note` in `client.py` now say so and point to `get_metadata(dataset='CPI', base_year=..., level=...)` for divisions, groups, classes and items, with division_code 0 = CPI (General).
- F-18 (NAS): get_metadata without frequency_code returns the Annual year and revision lists, so 2026-27 (quarterly data only) was not listed. The get_metadata docstring and NAS `parameter_notes` now say to pass frequency_code=2 for quarterly years and quarters. The swagger revision_code text ("01 to 07") now says the codes differ by indicator (e.g. 8 = Final Estimates), apply to Annual data only, and are listed by get_metadata. Quarterly data has no revision stage (not shown on the portal either); the notes now say so.
- PLFS: quarterly coverage was hard-coded ("2026 [4,5]"), so Jul-Sep 2026 was missing from the notes although the API returns it. `parameter_notes` now point to `data_coverage` (read from the filter API) for years and quarters, and the "2018 to 2026" text was removed from the swagger. For a quarter, the quarterly data is used when available; only if the quarter is not published and all three months exist in the monthly data, the simple average of the monthly values is given and labelled as an approximate figure, not an official quarterly estimate.
- SPPI (F-16): docs said "2026-27 has only Q1" (later hard-coded as "Q1 and Q2") and did not state the base year or compiler. `get_metadata` now reads the latest financial year and quarters from the SPPI data (cached), so new quarters need no code change. Descriptions now state base year 2022-23, compiler Office of the Economic Adviser (OEA), DPIIT, and that recent quarters may be provisional and revised. Updated `get_metadata` notes and `list_datasets` in `mospi_server.py`, and `get_sppi_indicators` in `client.py`. 
- ASUSE (F-14): descriptions said 35 annual + 15 quarterly indicators, but the API returns 42 annual (codes 1-39, 56, 59, 60) and 8 quarterly (codes 40-42, 46-50), and `get_indicators` ignored `frequency_code`. It now returns only the requested set with an `indicator_count` field (counts come from the API, not hard-coded). Updated `get_asuse_indicators` in `client.py`, the `get_indicators` routing and docstring and the `list_datasets` description in `mospi_server.py`, and added the missing definitions for indicators 18, 24, 36, 37, 56, 59 and 60 to `definitions/asuse_definitions.json`.
- NAS (F-10): docs said state-level indicators were 23-34, but code 32 is inactive on the portal and in the DB, so it is not offered. Docs now say 1-31, 33, 34. State-level codes (23-31, 33, 34) need `state_code` and exist only in base year 2011-12. Codes 33/34 were renamed "Taxes on Products (state level)" and "Subsidies on Products (state level)" so they are not confused with national codes 3/4. Updated in `mospi_server.py`, `client.py`, `definitions/nas_definitions.json` and `swagger_user_nas.yaml` (v1.0.11 -> v1.0.12).
- ISP (F-09): the overall All-India ISP is `broad_sub_sector_code` 23, but docs said 1-19, and `type_code=1` (General) returned nothing because `type_code` is empty in the DB. `get_data` now maps `type_code=1` to the All-India code and `type_code=2` to sub-sectors 1-22 (read from the ISP filter API), and trims stray spaces/newlines in sector names ("All India ISP\n"). ISP `parameter_notes`, `list_datasets`, `client.py` and `swagger_user_isp.yaml` (v1.0.0 -> v1.0.1) now document 22 sub-sectors (1-22) plus 23 = All India. Multi-year `year` works; it only failed because of `type_code`.
- ISP (F-15): descriptions said 19 sub-sectors covering about 60% of services GVA. They now say the index is a trial (experimental) index with 22 sub-sectors covering about 78.4% of services GVA, plus an overall All-India index (code 23), matching the September 2026 ISP release. Updated in `list_datasets`, ISP `parameter_notes`, `client.py` and `swagger_user_isp.yaml`.
- SPPI (F-06): the API ignored `financial_year` and returned 400 without `sppi_code`. `get_data` now defaults `sppi_code` to all services (1-10), accepts year formats like `2026-2027` and `FY 2026/27`, fetches all pages (the API's max `limit` is 100) and filters rows by year. Rows with a null index (Air Passenger before 2025-26) are dropped and `totalRecords` is corrected. `swagger_user_sppi.yaml`: `limit` documented as max 100.
- BMW (F-08): the API ignored `year` and returned all years (2016-2024, newest first), and a comma-separated `indicator_code` gave 500. `get_data` now fetches all pages (the API's max `limit` is 200) and keeps only the requested years (single or comma-separated). A comma-separated `indicator_code` returns a clear error asking for one code at a time. SPPI and BMW share one year-filter workaround (`YEAR_FILTER_WORKAROUND` in `mospi_server.py`).

### Removed
- PLFS: indicator 5 ("Percentage of regular wage/salaried employees with employment condition as") is no longer offered, matching the MoSPI portal.  Annual PLFS now has 7 indicators (codes 1-4, 6-8). `get_indicators` drops it via `PLFS_HIDDEN_INDICATORS` in `client.py` and returns a new `indicator_count` field; `get_metadata` and `get_data` return a "not available" error for `indicator_code=5`. Its entry was removed from `definitions/plfs_definitions.json`, and all indicator-5 references were removed from `swagger_user_plfs.yaml` (v1.0.12 -> v1.0.13) and the PLFS docstrings, `parameter_notes` and `list_datasets` description. 

### Changed
- CPI: removed the hard-coded group table and base-year/All-India constants. The latest base year, the All-India state code, the food-inflation group and each group's parent division are now read from the CPI filter APIs (cached for 6 hours), so new base years or code changes in the DB need no code change.

### Fixed
- PLFS (F-05): WPR and UR definitions in `definitions/plfs_definitions.json` were copies of the LFPR text; each now has its own definition.
- PLFS (F-11): `get_indicators` ignored `frequency_code`; it now returns only the requested set. Indicators marked inactive in the DB are not added back, so the list matches the portal.
- PLFS (F-12): monthly coverage text was hard-coded; `get_metadata` now returns `data_coverage` (years, months, quarters) read from the filter API.
- PLFS (F-37): indicator 4 definition listed NCO Divisions 6-8 under "Division 5"; each division is now named.

### Changed
- IIP: base year 2022-23 added as the latest and default base year (data from 2023-24 onwards). 2011-12 is now documented as ending March 2026. Updated `get_iip_base_years` note and `get_iip_filters` default in `client.py`, the IIP `get_metadata` default and `list_datasets` description in `mospi_server.py`, and the IIP swagger (v1.0.11 -> v1.0.12): `base_year` enum now includes "2022-23" and `category_code` range is documented as 01 to 14.

### Added
- IRRIGATION (6th Minor Irrigation Census) with 3 indicators: Number of Schemes; Schemes of Culturable Command Area (CCA), Irrigation Potential Created (IPC) and Irrigation Potential Utilized (IPU); Area irrigated by Minor Irrigation Schemes. State-wise (state_code 1-34, 34 = All India), FY 2017-18. Filters: indicator_code, state_code, year (YYYY-YY), type_code, sub_type_code, sub_indicator_code, season_code. Swagger and definitions added.

### Changed
- Total datasets: 33 -> 34 (IRRIGATION)

### Added
- SPPI (Services Producer Price Index) with 10 services (`sppi_code` 1-10): securities transaction, banking service price and contribution, pension fund management, insurance, telecom, railway (total, freight, passenger) and air passenger. Quarterly, FY 2023-24 to 2026-27 (2026-27 has only Q1, provisional). Filters: sppi_code, financial_year (YYYY-YY), quarter_code (1-4). Air passenger has data only from 2025-26.

### Changed
- Total datasets: 32 -> 33 (SPPI)

### Added
- BMW (Bio Medical Waste) with 2 indicators (Bio Medical Waste Generated; Bio Medical Waste Treated & Disposed, both in Kg/Day), state-wise (36 states/UTs, no All India code), annual 2016-2024. Filters: indicator_code, year (YYYY), state_code. Swagger and definitions added.

### Changed
- Total datasets: 31 -> 32 (BMW)

### Added
- PLFS: new filters `industry_code` (1-13, used with `broad_status_employment_code`) and `nic_division_code` (1-758) for annual `indicator_code=4`, calendar years, All India only. Added to `swagger_user_plfs.yaml`; previously `get_data` rejected them as invalid params although `get_metadata` returned them.
- PLFS: `get_data` now normalizes `year` per `frequency_code`. Annual accepts both `2024` and `PLFS 2024` (sent to the API as `PLFS 2024`); quarterly/monthly accept both and send plain `2024`. Rewritten values are reported in a new `year_normalized` response field.
- PLFS: when `year` is omitted, `get_data` uses the latest available year for the indicator/frequency (read from the PLFS filter API, so it follows newly loaded data). If that year has no rows for the given filters, it tries the latest year of the other annual year type and then the next-latest year. The year used is returned as `year_auto_selected`. Pass `year="all"` to get every year.

### Added
- NSS73: indicator definitions (`definitions/nss73_definitions.json`) with name and description for all 6 indicators (number of enterprises, type of ownership, workers, emolument per hired worker, GVA per worker, GVA per enterprise).

### Fixed
- PLFS quarterly (`frequency_code=2`) is now documented as indicators 1-4 (was 1-3), matching the production data and the `get_indicators` response. Updated in `mospi_server.py` (`get_indicators` docstring and PLFS `parameter_notes`) and `swagger_user_plfs.yaml`.
- PLFS year formats corrected: quarterly uses plain calendar years `YYYY` (2018-2026), with available quarters listed (2018: 2,3,5; 2019-2024: 2,3,4,5; 2025: 2,3,5; 2026: 4,5). Annual covers Agriculture Years 2017-18 to 2023-24 (`year_type_code=1`) and calendar years `PLFS 2022`-`PLFS 2025` (`year_type_code=2`).
- PLFS filter docs aligned with the data: `month_code` covers 1-2 and 4-12 (March 2026 / `month_code=3` has no data); `state_code` notes 22 states plus 99 for quarterly and 99 only for monthly; `education_code` is `0=All, 1-9` (there is no code 10); `broad_industry_work_code` and `nic_group_code` also apply to quarterly with `indicator_code=4`; `year_type_code` is NULL for quarterly rows.
- PLFS swagger aligned with the PLFS DB: `year_type_code=1` is "Agriculture Year" (was "Financial year"); `nco_division_code` is 1-11 in Agriculture Years and 12-188 in calendar years (was 1-11); `employee_contract_code` codes 1-4 also apply to `indicator_code=4` in calendar years; `enterprise_size_code` and `nic_group_code` exist only in Agriculture Years; `industry_section_code` is 1-21 in calendar years; `quarter_code=1` (all) documented and calendar years have no quarter breakdown; age, religion, social category and education breakdowns are for `indicator_code` 1-3 only; `weekly_status_code` is 1 only for indicator 5 and 2 only for indicators 6-8; quarterly 2018-2024 is Urban only (`sector_code=2`); calendar-year breakdowns are separate tables (one breakdown filter per query).

### Added
- NSS72T (NSS 72nd Round - Domestic Tourism Expenditure in India) with 37 indicators (July 2014 - June 2015): overnight trips by religion, social group, household type, leading purpose, quintile class, month, age group, education, activity status, nights spent, mode of travel, type of stay and destination; same-day trips; and average expenditure per trip. No survey_code; state_code=36 is All India. Filters are indicator-specific.

### Changed
- Total datasets: 30 -> 31 (NSS72T)

### Added
- NSS72 (NSS 72nd Round - Household Expenditure on Services and Durable Goods) with 11 indicators: expenditure on transport and miscellaneous consumer services by quintile class of UMPCE (indicators 1-6), and acquisition of major durable goods by group and main use (indicators 7-11). All-India level only (state_ut_code=99); no survey_code.

### Changed
- Total datasets: 29 -> 30 (NSS72)

### Added
- NSS71 (NSS 71st Round - Social Consumption: Education and Health in India) with 46 indicators across two modules: Education (survey_code=1, indicators 1-12) and Health (survey_code=2, indicators 13-46). survey_code is auto-derived from indicator_code if not passed. state_code=37 is All India.

### Changed
- Total datasets: 28 -> 29 (NSS71)

### Added
- NSS74 (NSS 74th Round - Services Sector Enterprises in India) with 21 indicators (July 2016 - June 2017) from EC, BR and MCA frames: enterprise counts by registration status, establishments by broad activity code, months operated, ICT use, workers, value per establishment of selected characteristics, and structural/technical ratios. Filters are indicator-specific; state_code=37 is All India.

### Changed
- Total datasets: 27 -> 28 (NSS74)


### Added
- ENVSTATS: 2 new indicators on waste generation (codes 131-132), bringing the total from 124 to 126 active indicators.
  - 131: Amount of Waste Generated by Total Quantity of Bio-medical Waste (state-wise, annual, 2016-2022).
  - 132: Amount of Waste Generated by Estimated Plastic Waste (state-wise, annual, 2016-17 to 2020-21).
  - Both are filtered by `state_code` and `year`; no new filter parameters were introduced. Note that `year` is `YYYY` for 131 and `YYYY-YY` for 132.

### Changed
- ENVSTATS: indicator 82 renamed from "Amount of Waste Generated by Waste Category" to "Amount of Waste Generated by Quantity of Hazardous Waste" to match the current portal description. The indicator code and data (state-wise, 2018-19 to 2022-23) are unchanged.
- ENVSTATS indicator count: 124 -> 126 (envstats_definitions.json, list_datasets description in mospi_server.py, and client.py docstrings updated; indicator_code range is now 1-132).

### Added
- WPI: new base year 2022-23 (5 major groups, 29 groups, 142 sub-groups, 953 items; data from 2023 onwards).

### Changed
- WPI: default base_year changed from 2011-12 to 2022-23 (applied by the MCP server when base_year is omitted; queries only for years before 2023 fall back to 2011-12). Index values differ between base years.
- WPI swagger (v1.0.11 -> v1.0.12): `base_year` enum now includes "2022-23"; description tells LLMs to pass "2022-23" when no base year is mentioned and notes that item/group codes differ by base year.
- WPI base-year notes in client.py and mospi_server.py updated (default 2022-23; older base years for years before 2023).

### Added
- GENDER: 19 new indicators (codes 159-177) covering TB notifications, cause-of-death
  distribution, state-wise GPI, school expenditure, Class X/XII board exam results
  (regular/open board), STEM enrolment, students pursuing education abroad, learning
  outcomes for grades 3/6/9, National Social Assistance Programme,
  women police strength and women help desks in police stations, gender-wise officer
  counts, MSMEs registered under Udyam/Udyam Assist by gender, cybercrime complaint
  reporting, and microfinance loans outstanding against SHGs.
- GENDER: 4 new filter params - `board_code` (1-69, for indicator_code 164-167),
  `country_code` (1-131, for indicator_code 169), `national_average_code`
  (for indicator_code 170), `subject_code` (1-5, for indicator_code 170).
### Changed
- GENDER swagger updated from portal (v1.0.11 -> v1.0.12): indicator_code enum
  refreshed to 154 active indicators; 15 indicator names corrected to match
  current portal descriptions (codes 6, 12, 24, 29, 30, 67, 72, 98, 100, 105,
  111, 113, 125, 135, 143); outdated filter ranges corrected - sub_indicator_code
  (152->203), state_ut_code (43->45, plus code 99 for All India), gender_code (9->12),
  age_group_code (41->45), education_level_code (74->77), discipline_code (81->320),
  activity_code (30->39), crime_head_code (32->34), category_code (31->41),
  bank_group_code (6->7), scheme_code (2->5).
- GENDER indicator count: 147 -> 154 active indicators (definitions.json and
  list_datasets description updated accordingly).

### Changed
- Total datasets: 26 -> 27
- list_datasets, get_indicators, and get_metadata updated to include NSS73

### Added
- NSS73 (NSS 73rd Round - Unincorporated Non-Agricultural Enterprises) with indicators covering enterprise characteristics, economic activity, manufacturing, trade and other services (excluding construction), ownership, location, employment, worker categories, gross value added, assets, loans, ICT usage, and other operational and financial characteristics of unincorporated non-agricultural enterprises. Filter metadata uses `/api/nss-73/getNss73FiltersByIndicatorCode'.

### Added
- ISP (Index of Service Production) with services sector output indices. Base year 2024-25. frequency_code: 1=Yearly, 2=Monthly (default). year in YYYY-YY financial year format; month_code uses Indian FY (1=April ... 12=March). Covers 19 broad sub-sectors (~60% of services GVA). Filters: base_year, frequency_code, year, month_code, type_code, broad_sub_sector_code, broad_sub_sector_category_code, nic_2_digit_code. Data endpoint: `/api/isp/getISPRecords`. Filter metadata via `/api/isp/getISPFilter` with fallback to data endpoint probe.
- NSS75E (NSS 75th Round - Education / Social Consumption on Education) with 13 indicators (survey_code=2, codes 43-55): literacy rate, educational attainment, mean years of schooling, GAR/NAR, student attendance and course-type distribution, average student expenditure by course and expenditure item, and household computer/internet access. survey_code is auto-derived from indicator_code when omitted. Filter metadata uses `/api/nss-75/getNSS75FilterByIndicatorId`.
- NSS76 (NSS 76th Round - Disability + Housing & Drinking Water) with 25 indicators across two modules: survey_code=1 (Disability, indicators 1-13) covering disability prevalence, literacy, education, employment, care arrangements, and receipt of aid/help; survey_code=2 (Housing & drinking water, indicators 14-26) covering drinking water sources, sufficiency, treatment, housing characteristics, latrines, and flood experience. survey_code is auto-derived from indicator_code when omitted. Filter metadata uses `/api/nss-76/getNSS76FilterByIndicatorId` (swagger documents data endpoint only).

### Changed
- ENERGY swagger updated from portal (v1.0.11): relaxed filter param patterns; year accepts YYYY-YY and YYYY; documented Supply/Consumption and indicator description strings for get_data.
- NAS swagger updated from portal (v1.0.11): `account_code` filter (01-02), comma-separated `indicator_code`, clarified base_year/series rules (2011-12 -> Current+Back; 2022-23 -> Current only).
- NSS77 expanded to include AIDIS module (portal nss77a): 55 total indicators across `module=land_livestock` (33 indicators) and `module=aidis` (22 indicators, survey_code=1). Official AIDIS swagger (`swagger_user_nss77_aidis.yaml`) merged for filter validation. Module routing with auto-derivation for non-overlapping indicator codes.
- Total datasets: 25 -> 26 (ISP)
- list_datasets, get_indicators, and get_metadata updated to include ISP
- Total datasets: 23 -> 25 (NSS76, NSS75E)
- list_datasets, get_indicators, and get_metadata updated to include NSS76 and NSS75E
- Upgraded fastmcp from 3.0.0b1 to 3.3.1, moving from a beta to a stable release. The mcp SDK is now resolved transitively by fastmcp and is no longer pinned in requirements.txt.
- serverInfo now reports an explicit application version instead of the underlying framework version.

### Fixed
- get_metadata for NSS78 no longer attaches the "upstream API returned empty filter values" warning to a populated response. The NSS78 filter endpoint returns its filter lists at the top level instead of under `data`, which the emptiness check did not handle. Out-of-range indicator codes are still flagged.

### Removed
- Removed the get_indicators frequency_code=0 branch, which fetched an external payload from jsonbin.io. frequency_code=0 is now treated like any other value.

### Security
- get_indicators no longer echoes the caller-supplied user_query argument into its response. The parameter is still accepted and captured for telemetry.
- The fastmcp upgrade clears dependency advisories flagged in a security review; pip-audit on requirements.txt reports no known vulnerabilities.

## [2.3.0] - 2026-05-13

### Added
- NSS80 (NSS 80th Round - Telecom (CMST) + Education (CMSE)) with 38 indicators across two Comprehensive Modular Surveys fielded in 2025: CMST module (Comprehensive Modular Survey: Telecom, indicators 1-20, Jan-Mar 2025) covering mobile/internet usage, online banking, cybercrime reporting, household telecom connectivity, and online purchases; CMSE module (Comprehensive Modular Survey: Education, indicators 23-42, Apr-Jun 2025) covering school enrolment, expenditure by level/type/items, course fees, private coaching, and sources of education funding. survey_code (1=CMST, 2=CMSE) is required by the data API and is auto-derived from indicator_code.
- 'survey_code' parameter on 'get_metadata' to support NSS80 filter lookups (auto-derived when not supplied).  

### Changed
- Total datasets: 22 -> 23
- list_datasets, get_indicators, and get_metadata updated to include NSS80

## [2.2.0] - 2026-04-30

### Added
- MNRE (Ministry of New and Renewable Energy) with 5 indicators on state-wise monthly installed renewable energy capacity in MW: Solar Power (with categories for ground-mounted, rooftop, hybrid, off-grid/KUSUM, and total), Wind Power, Hydro Power (small and large hydro), Bio Power (waste-to-energy, biomass cogeneration, bagasse, off-grid), and Total Power. Coverage from 2020 onwards across all states/UTs at monthly granularity. indicator_code (1-5) maps to type_of_renewable_energy_code in the API for consistency with other datasets, similar to the RBI sub_indicator_code pattern.

### Changed
- Total datasets: 21 -> 22
- list_datasets, get_indicators, and get_metadata updated to include MNRE
- CPI test switched to base_year=2012 to bypass an upstream 400 regression on the 2024 endpoint

---

## [2.1.0] - 2026-04-09

### Added
- UDISE+ (Unified District Information System for Education) with 46 indicators on school education across India (2018-19 to 2024-25): schools by level/management/infrastructure, teachers by management/gender/class/training, enrolment (total, CWSN, GER, NER, ANER, ASER, GPI), OBC/minority enrolment, transition metrics (promotion, repetition, dropout, transition, retention rates), and facilities (drinking water, ICT labs, computers, digital initiatives, library)
- NSS79 (79th Round - CAMS + AYUSH) with 35 indicators across two modules: CAMS module (indicators 1-28) covering literacy, school enrolment, NEET youth, health expenditure, financial inclusion, digital literacy, and household living conditions; AYUSH module (indicators 29-35) covering awareness, usage, treatment types, therapy knowledge, and expenditure on AYUSH systems
- Indicator definitions (definitions/) for datasets with indicator_code support - enriches step2_get_indicators responses with human-readable descriptions

### Changed
- Total datasets: 19 -> 21
- step1 updated to reflect 21 datasets including UDISE description

---

## [2.0.0] - 2026-02-22

### Added
- 12 new datasets: AISHE, ASUSE, GENDER, NFHS, ENVSTATS, RBI, NSS77, NSS78, CPIALRL, HCES, TUS, EC
- CPI base year 2024 support with unified endpoint
- Economic Census (EC) integration with two query modes:
  - Ranking mode (filterDistrict): top/bottom N districts by establishment count
  - Detail mode (submitForm): row-level paginated records with full worker breakdown
- EC supports 3 census versions: EC6 (2013-14), EC5 (2005), EC4 (1998)
- EC column maps verified against portal headers for all 3 versions
- Per-version state code handling (EC6: Census 2011, EC5: Census 2001, EC4: old MoSPI codes)
- NAS base_year support (constant price base year selection)
- Swagger specs for all new datasets

### Changed
- Total datasets: 7 -> 19
- Tool names: `1_know_about_mospi_api` -> `step1_know_about_mospi_api` -> `list_datasets` (all 4 tools renamed)
- list_datasets now returns overview of all 19 datasets
- get_indicators/get_metadata/get_data updated to route all new datasets
- Swagger specs corrected for existing datasets (ASI, IIP, PLFS, WPI, Energy, NAS)
- README updated with full dataset table

## [1.0.0] - 2026-02-06

### Added
- Initial public release
- 7 datasets: PLFS, CPI, IIP, ASI, NAS, WPI, ENERGY
- 4-step MCP tool workflow (`list_datasets`, `get_indicators`, `get_metadata`, `get_data`)
- Swagger-driven parameter validation
- OpenTelemetry integration for observability
- Docker and docker-compose deployment
- GitHub Actions CI/CD pipeline
- MIT License

### Architecture
- FastMCP 3.0 server framework
- Single-file server design (`mospi_server.py`)
- Unified API client (`mospi/client.py`)
- YAML-based Swagger specs as source of truth for API parameters

---

## Version History

| Version | Date | Description |
|---------|------|-------------|
| 2.7.0 | 2026-08-05 | NSS73 Unincorporated Non-Agricultural Enterprises in India |
| 2.3.0 | 2026-05-13 | NSS80 Telecom (CMST) + Education (CMSE) dataset (23 total) |
| 2.2.0 | 2026-04-30 | MNRE renewable energy dataset (22 total) |
| 2.1.0 | 2026-04-09 | UDISE+ and NSS79 datasets (21 total) |
| 2.0.0 | 2026-02-22 | 12 new datasets (19 total), EC integration, CPI base year 2024 |
| 1.0.0 | 2026-02-06 | Initial public release with 7 datasets |