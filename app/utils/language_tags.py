"""Single-responsibility RFC 5646 / BCP-47 language tag validation and normalization."""

from __future__ import annotations

import re
from typing import Sequence

from app.config import AppConstants

# Strict syntactic BCP-47 / ISO-639 allowlist:
# primary (2-3 letters) [-script (4 letters)] [-region (2 letters or 3 digits)] [-variant (5-8 alnum or digit+3 alnum)]*
_BCP47_TAG_RE = re.compile(
    r"^[A-Za-z]{2,3}(?:-[A-Za-z]{4})?(?:-(?:[A-Za-z]{2}|\d{3}))?(?:-(?:[A-Za-z0-9]{5,8}|\d[A-Za-z0-9]{3}))*$"
)
_MKVTOOLNIX_INVALID_LANG_RE = re.compile(
    r"(?:is not a valid(?: IETF BCP 47)? language(?: tag)?|invalid language|cannot parse language|not a valid ISO 639)",
    re.IGNORECASE,
)


def is_valid_bcp47_language_tag(raw: str | None) -> bool:
    """Return True when `raw` is a syntactically valid ISO-639 or BCP-47 tag."""
    if not raw or not isinstance(raw, str):
        return False
    cleaned = raw.strip()
    if not cleaned or len(cleaned) > AppConstants.BCP47_MAX_TAG_LEN:
        return False
    return bool(_BCP47_TAG_RE.match(cleaned))


def normalize_bcp47_language_tag(raw: str) -> str:
    """Validate and canonicalize BCP-47 casing (e.g. `es-419`, `pt-BR`, `zh-Hans`, `eng`).

    Raises `ValueError` for empty, malformed, or unsafe tags.
    """
    cleaned = str(raw or "").strip()
    if not is_valid_bcp47_language_tag(cleaned):
        raise ValueError(
            f"Invalid language tag {raw!r}: use a 2-3 letter ISO-639 code or valid BCP-47 tag "
            "(e.g. 'eng', 'es-419', 'pt-BR', 'zh-Hans')."
        )

    parts = cleaned.split("-")
    canonical: list[str] = [parts[0].lower()]
    for subtag in parts[1:]:
        if len(subtag) == 4 and subtag.isalpha():
            canonical.append(subtag.capitalize())
        elif len(subtag) == 2 and subtag.isalpha():
            canonical.append(subtag.upper())
        else:
            canonical.append(subtag.lower())
    return "-".join(canonical)


def validate_optional_language_tag(raw: str | None) -> str | None:
    """Validate and canonicalize an optional language tag for Pydantic request models."""
    if raw is None:
        return None
    cleaned = raw.strip()
    if not cleaned:
        return None
    return normalize_bcp47_language_tag(cleaned)


def has_regional_subtag(raw: str | None) -> bool:
    """Return True when `raw` is a valid BCP-47 tag carrying a script/region/variant subtag."""
    if not raw:
        return False
    cleaned = raw.strip()
    return "-" in cleaned and is_valid_bcp47_language_tag(cleaned)


def resolve_effective_track_language(
    language: str | None,
    language_ietf: str | None = None,
) -> str:
    """Resolve the canonical display/edit language tag for a Matroska track.

    Preserves regional/script BCP-47 tags (e.g. `es-419`, `pt-BR`, `zh-Hans`) when present,
    while keeping familiar 3-letter ISO-639-2 codes (`eng`, `hin`, `und`) for plain tracks
    whose `language_ietf` is just a bare 2-letter primary code (`en`, `hi`).
    """
    if has_regional_subtag(language_ietf):
        assert language_ietf is not None
        return normalize_bcp47_language_tag(language_ietf)
    cleaned_legacy = (language or "").strip()
    if cleaned_legacy and is_valid_bcp47_language_tag(cleaned_legacy):
        return normalize_bcp47_language_tag(cleaned_legacy)
    cleaned_ietf = (language_ietf or "").strip()
    if cleaned_ietf and is_valid_bcp47_language_tag(cleaned_ietf):
        return normalize_bcp47_language_tag(cleaned_ietf)
    return AppConstants.DEFAULT_LANGUAGE


def extract_base_iso639_2(raw: str | None) -> str:
    """Map an ISO-639 or regional BCP-47 tag (`es-419`, `pt-BR`, `zh-Hans`) to its ISO-639-2 base."""
    if not raw:
        return AppConstants.DEFAULT_LANGUAGE
    cleaned = raw.strip().lower()
    if cleaned in ("", "und", "null", "unknown", "none"):
        return AppConstants.DEFAULT_LANGUAGE
    primary = cleaned.split("-", 1)[0]
    return AppConstants.ISO_LANG_ALIAS_MAP.get(primary, primary)


def resolve_language_display_name(raw: str | None) -> str:
    """Return human-readable display name for ISO-639 or regional BCP-47 tags."""
    cleaned = (raw or "").strip()
    if not cleaned:
        return ""
    lower = cleaned.lower()
    if lower == AppConstants.DEFAULT_LANGUAGE:
        return ""

    regional = AppConstants.REGIONAL_LANGUAGE_DISPLAY_LABELS.get(lower)
    if regional:
        return regional

    direct = AppConstants.LANGUAGE_DISPLAY_LABELS.get(lower)
    if direct:
        return direct.split(" (", 1)[0].strip()

    if "-" in cleaned:
        parts = cleaned.split("-")
        base_code = parts[0].lower()
        base_iso = AppConstants.ISO_LANG_ALIAS_MAP.get(base_code, base_code)
        base_label = AppConstants.LANGUAGE_DISPLAY_LABELS.get(base_iso)
        base_name = base_label.split(" (", 1)[0].strip() if base_label else base_code.upper()
        suffix = "-".join(
            p.capitalize() if len(p) == 4 and p.isalpha() else (p.upper() if len(p) == 2 and p.isalpha() else p)
            for p in parts[1:]
        )
        return f"{base_name} ({suffix})"

    return cleaned.upper()


def extract_mkvtoolnix_language_error(lines: Sequence[str]) -> str | None:
    """Detect MKVToolNix IANA language registry rejections and return a clear user-facing error."""
    for raw_line in lines:
        line = (raw_line or "").strip()
        if not line:
            continue
        if _MKVTOOLNIX_INVALID_LANG_RE.search(line):
            return (
                f"Invalid BCP-47 language tag rejected by MKVToolNix IANA registry: {line}. "
                "Use a standard ISO-639 code (e.g. eng, spa) or registered BCP-47 tag "
                "(e.g. es-419, pt-BR, zh-Hans)."
            )
    return None
