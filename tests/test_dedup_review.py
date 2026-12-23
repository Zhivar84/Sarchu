"""Review of the cached crawler against the pre-cache 500-row reference."""

from sarchu.crawler import SignatureCache
from sarchu.extract import (
    ExistingSignature,
    build_shingles,
    classify_duplicate,
    content_digest,
    extract_html,
)
from sarchu.store import Document, database, delete, upsert

BODY = "A short licensed note about geometry and the history of algebra."


def _put(db, number, body):
    upsert(
        db,
        Document(
            url=f"https://source.example/{number}",
            title=f"Document {number}",
            lang="en",
            content_level="full_text" if body else "metadata",
            text=body,
            license="CC0",
        ),
    )


def _copy():
    return extract_html(
        f'<html lang="en"><title>Mirror</title><body><main><p>{BODY}</p></main></body></html>'.encode(),
        page_url="https://mirror.example/copy",
    )


def _reference(db):
    rows = db.execute("SELECT url,lang,body FROM documents ORDER BY id DESC LIMIT 500")
    return classify_duplicate(
        _copy(),
        [
            ExistingSignature(url, url, lang, content_digest(body), build_shingles(body))
            for url, lang, body in rows
            if body
        ],
    )


def test_second_exact_copy_remains_after_removing_the_newer_one(tmp_path):
    with database(tmp_path / "copies.db", write=True) as db:
        with db:
            _put(db, 1, BODY)
            _put(db, 2, BODY)
        cache = SignatureCache()
        assert cache.classify(db, _copy()).kind == "exact"
        delete(db, "https://source.example/2", reason="noindex")
        ref = _reference(db)
        assert ref.kind == "exact" and ref.matched_url == "https://source.example/1"
        assert SignatureCache().classify(db, _copy()) == ref
        assert cache.classify(db, _copy()) == ref


def test_metadata_rows_count_towards_the_original_window(tmp_path):
    with database(tmp_path / "window.db", write=True) as db:
        with db:
            _put(db, 1, BODY)
            for i in range(2, 502):
                _put(db, i, "")
        ref = _reference(db)
        assert ref.kind == "unique"
        assert SignatureCache().classify(db, _copy()).kind == ref.kind
