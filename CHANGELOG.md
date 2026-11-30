# Changelog

## 5.13.0
  * WP-37267: Rebuild the scanner mirror (Pipfile, Pipfile.lock) from the Poetry runtime lock without the dev group. This removes certifi 2026.6.17 (CVE-2026-117611), which only the stale mirror listed; the runtime lock does not install certifi. No runtime dependency versions change.
  * The app-api import-activity consumer must select connector tag v5.13.0 after release.

## 5.11.0
  * WP-36956: Require aiohttp >= 3.14.4 for CVE-2026-128127, CVE-2026-128128, CVE-2026-128130, and CVE-2026-128131; refresh the Poetry runtime lock and flattened scanner dependencies, including the required yarl update.
  * Release connector tag v5.11.0 before merging the paired app-api import-activity consumer update.

## 5.10.0
  * WP-36206: Set security-overrides floors `fsspec` >= 2026.6.0 (CVE-2026-104851) and `multidict` >= 6.9.1 (CVE-2026-104874); locks resolve to those patched versions. Bump `file-processors` to v4.10.0.
  * The app-api import-activity consumer must select connector tag v5.10.0 after release. The scanner mirror remains flattened; the application installs without the optional dev group.

## 5.9.0
  * WP-36464: Pin optional development dependencies to filelock 4.2.1 (CVE-2026-112940, CVE-2026-112907, CVE-2026-112913) and virtualenv 21.14.9 (CVE-2026-113721, CVE-2026-113719). Refresh both dependency locks, including required packaging and python-discovery updates.
  * The app-api import-activity consumer must select connector tag v5.9.0 after release. The scanner mirror remains flattened; the application installs without the optional dev group.

## 1.0.2
  * If paramiko returns to us a null `st_mtime` for a file then default to utcnow to force the file to sync
