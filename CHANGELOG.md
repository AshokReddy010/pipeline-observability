# Changelog

## 1.1.0 (23 December 2026)

- Python 3.11 or later (3.10 reached end of life in October 2026); code modernised for 3.11.
- Licence metadata as an SPDX expression, which setuptools requires from February 2027.
- Dependency audits with pip-audit, CodeQL static analysis and weekly Dependabot updates; a security policy.
- CI and the monitor on current versions of the GitHub Actions they use.

## 1.0.0 (November 2026)

First release; the monitor has run every 3 hours since 13 November 2026.

- Three real public feeds (USGS earthquakes, Wikipedia top articles, Chicago crimes) fetched, profiled and compared
  with their own history.
- Monitors for availability, freshness, volume (robust z-scores with weekday baselines), schema, completeness,
  uniqueness and distribution drift (population stability index).
- Incidents opened and closed as GitHub issues; a static status page that reads the committed status document.
