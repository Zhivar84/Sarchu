"""Attach real Wikimedia interlanguage aliases (langlinks) to Wikipedia docs in a DB.

Makes at most two polite batched MediaWiki API requests (one for enwiki->fa,
one for fawiki->en) using an explicit User-Agent. Preserves document text and
provenance, adds cross-language titles to `aliases` and records entity links.
"""

import json
import sys
import urllib.parse
import urllib.request
from pathlib import Path

from sarchu.entities import Entity, upsert_entity
from sarchu.store import Document, database, upsert

UA = "SarchuBot/0.2 (+https://github.com/Zhivar84/Sarchu)"


def _fetch_langlinks(host: str, titles: list[str], target_lang: str) -> dict[str, str]:
    if not titles:
        return {}
    params = urllib.parse.urlencode(
        {
            "action": "query",
            "prop": "langlinks",
            "lllang": target_lang,
            "lllimit": "500",
            "titles": "|".join(titles),
            "format": "json",
            "redirects": "1",
        }
    )
    url = f"https://{host}/w/api.php?{params}"
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=20) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    pages = data.get("query", {}).get("pages", {})
    out: dict[str, str] = {}
    for page in pages.values():
        src_title = page.get("title")
        links = page.get("langlinks") or []
        if src_title and links and links[0].get("*"):
            out[str(src_title)] = str(links[0]["*"])
    return out


def enrich_database(db_path: Path) -> dict[str, int]:
    stats = {"en_updated": 0, "fa_updated": 0, "entities": 0}
    with database(db_path) as db:
        en_rows = db.execute(
            "SELECT * FROM documents WHERE url LIKE 'https://en.wikipedia.org/wiki/%'"
        ).fetchall()
        fa_rows = db.execute(
            "SELECT * FROM documents WHERE url LIKE 'https://fa.wikipedia.org/wiki/%'"
        ).fetchall()

    en_titles = [
        urllib.parse.unquote(r["url"].split("/wiki/", 1)[1]).replace("_", " ") for r in en_rows
    ]
    fa_titles = [
        urllib.parse.unquote(r["url"].split("/wiki/", 1)[1]).replace("_", " ") for r in fa_rows
    ]
    en_to_fa = _fetch_langlinks("en.wikipedia.org", en_titles, "fa")
    fa_to_en = _fetch_langlinks("fa.wikipedia.org", fa_titles, "en")

    with database(db_path, write=True) as db:
        for row, title_key, mapping, target_lang, stat_key in [
            *(
                (r, t, en_to_fa, "fa", "en_updated")
                for r, t in zip(en_rows, en_titles, strict=True)
            ),
            *(
                (r, t, fa_to_en, "en", "fa_updated")
                for r, t in zip(fa_rows, fa_titles, strict=True)
            ),
        ]:
            cross_title = mapping.get(title_key)
            if not cross_title:
                continue
            aliases = list(dict.fromkeys([*json.loads(row["aliases"]), cross_title]))
            if aliases != json.loads(row["aliases"]):
                doc = Document(
                    url=row["url"],
                    title=row["title"],
                    lang=row["lang"],
                    kind=row["kind"],
                    content_level=row["level"],
                    license=row["license"],
                    text=row["body"],
                    aliases=aliases,
                    topics=json.loads(row["topics"]),
                    fetched_at=row["fetched_at"],
                    published_at=row["published_at"],
                    doi=row["doi"],
                )
                with db:
                    upsert(db, doc)
                stats[stat_key] += 1
            entity_slug = title_key.lower().replace(" ", "-")[:80]
            entity_id = f"work:wiki:{row['lang']}:{entity_slug}"
            # Keep entity IDs strictly ASCII-safe for Entity validator.
            if all(ch.isascii() and (ch.isalnum() or ch in "-._") for ch in entity_slug):
                upsert_entity(
                    db,
                    Entity(
                        id=entity_id,
                        kind="work",
                        canonical_name=title_key,
                        lang=row["lang"],
                        aliases=[(cross_title, target_lang)],
                    ),
                )
                stats["entities"] += 1
    return stats


def main() -> int:
    if len(sys.argv) < 2:
        print("usage: attach_langlinks.py <db_path>", file=sys.stderr)
        return 2
    result = enrich_database(Path(sys.argv[1]))
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
