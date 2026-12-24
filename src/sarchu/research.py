"""Extractive multi-source research summary without a generative model (P11).

Groups reposted sources so duplicates cannot inflate consensus, highlights
publication-date spread, flags prompt-injection patterns in untrusted document
text, binds every claim to a document revision and quote, and refuses to invent
evidence when the local corpus has none.
"""

import re
import sqlite3
from typing import Any

from .extract import content_digest
from .search import Search, retrieve

_INJECTION_RE = re.compile(
    r"(?:ignore (?:all )?previous instructions|system prompt|reveal (?:your )?key|"
    r"run shell|execute command|دستور(?:ات)? قبلی را نادیده بگیر|کلید محرمانه)",
    re.I,
)


def _first_relevant_sentence(text: str, terms: list[str]) -> str:
    sentences = [s.strip() for s in re.split(r"[.!؟?\n]+", text) if s.strip()]
    if not sentences:
        return ""
    lowered_terms = [t.casefold() for t in terms if len(t) >= 2]
    for sentence in sentences:
        folded = sentence.casefold()
        if any(t in folded for t in lowered_terms):
            return sentence[:280]
    return sentences[0][:280]


def synthesize_research(
    db: sqlite3.Connection,
    query: str,
    *,
    languages: list[str] | None = None,
    max_sources: int = 8,
) -> dict[str, Any]:
    """Build an extractive, citation-grounded research summary from local documents."""
    if max_sources < 1 or max_sources > 20:
        raise ValueError("invalid-max-sources")
    response = retrieve(
        db,
        Search(
            query=query,
            languages=languages or [],
            limit=min(max_sources * 2, 20),
            allow_partial=False,
        ),
    )
    items = response["items"]
    if not items:
        return {
            "status": "insufficient-evidence",
            "mode": "extractive-no-llm",
            "claims": [],
            "repost_groups": [],
            "date_spread": {"earliest": None, "latest": None},
            "flagged_untrusted": [],
        }

    terms = [t for t in query.split() if len(t) >= 2]
    groups: dict[str, list[dict[str, Any]]] = {}
    claims: list[dict[str, Any]] = []
    dates: list[str] = []
    flagged: list[dict[str, Any]] = []

    for item in items:
        row = db.execute(
            "SELECT id, revision, url, title, body, published_at, fetched_at "
            "FROM documents WHERE id=?",
            (item["id"],),
        ).fetchone()
        if row is None:
            continue
        body = str(row["body"])
        digest = content_digest(body)
        is_injected = bool(_INJECTION_RE.search(body))
        if is_injected:
            flagged.append(
                {"doc_id": row["id"], "url": row["url"], "reason": "untrusted-directive"}
            )
        entry = {
            "doc_id": row["id"],
            "revision": row["revision"],
            "url": row["url"],
            "title": row["title"],
            "published_at": row["published_at"],
            "fetched_at": row["fetched_at"],
            "untrusted_instruction_flagged": is_injected,
        }
        groups.setdefault(digest, []).append(entry)
        if row["published_at"]:
            dates.append(str(row["published_at"]))
        if len(groups[digest]) == 1 and len(claims) < max_sources:
            quote = _first_relevant_sentence(body, terms)
            if quote and not is_injected:
                claims.append(
                    {
                        "quote": quote,
                        "doc_id": row["id"],
                        "revision": row["revision"],
                        "url": row["url"],
                        "title": row["title"],
                        "published_at": row["published_at"],
                    }
                )

    repost_groups = [
        {"digest": digest[:16], "count": len(members), "members": members}
        for digest, members in groups.items()
    ]
    dates.sort()
    return {
        "status": "grounded" if claims else "insufficient-evidence",
        "mode": "extractive-no-llm",
        "claims": claims,
        "repost_groups": repost_groups,
        "date_spread": {
            "earliest": dates[0] if dates else None,
            "latest": dates[-1] if dates else None,
        },
        "flagged_untrusted": flagged,
    }
