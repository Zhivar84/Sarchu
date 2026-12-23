"""Small offline data fixture for the passage evaluator."""

import json
from pathlib import Path

import pytest

from sarchu.store import database


def test_passage_split_and_reference_id(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "tools"))
    import eval_passages as bench

    fixture = tmp_path / "input.json"
    data = [
        {
            "title": f"Topic {n}",
            "paragraphs": [
                {
                    "context": f"evidence{n}",
                    "qas": [
                        {
                            "id": f"{n}-a",
                            "question": f"evidence{n}",
                            "answers": [{"text": "uniqueanswer"}],
                        },
                        {
                            "id": f"{n}-b",
                            "question": "missing",
                            "answers": [],
                            "is_impossible": True,
                        },
                    ],
                }
            ],
        }
        for n in range(4)
    ]
    fixture.write_text(json.dumps({"data": data}), encoding="utf-8")
    folder = tmp_path / "benchmark"
    summary = bench.build(folder, fixture, fixture)
    assert summary["en"]["excluded_unanswerable"] == 4
    dev = bench.sample(folder, "dev", 100)["fa"]
    held = bench.sample(folder, "heldout", 100)["fa"]
    assert len(dev) == 1 and len(held) == 3
    assert {row["url"] for row in dev}.isdisjoint(row["url"] for row in held)
    with database(folder / "passages.db") as db:
        assert not db.execute("SELECT rowid FROM fts WHERE fts MATCH 'uniqueanswer'").fetchall()
        cases = [
            dev[0],
            dict(dev[0], url="https://passages.invalid/unknown"),
            dict(dev[0], query="x" * 257),
            dict(dev[0], query="absent"),
        ]
        result = bench.score(db, cases)
    assert result["invalid"] == result["empty"] == result["top1"] == 1
    assert result["hit_at_10"] == result["mrr_at_10"] == 0.25
    with pytest.raises(FileExistsError):
        bench.build(folder, fixture, fixture)
