import json
from datetime import datetime, timezone

from pipeline.consumer import Batch, KinesisRecord
from pipeline.enrich import DeadLetter, EnrichedArticle, RunningStats, enrich_batch, enrich_record, word_count

NOW = datetime.now(timezone.utc)


def rec(payload, seq="1"):
    data = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
    return KinesisRecord(seq, "pk", NOW, data)


def article(**over):
    a = {"article_id": "a1", "title": "Big News Today", "author": "Jo", "publish_date": "2026-03-04T10:20:30",
         "content": "One two three. Four five!  Six?"}
    a.update(over)
    return a


def test_enriches_with_correct_features():
    out = enrich_record(rec(article()), "shardId-0")
    assert isinstance(out, EnrichedArticle)
    assert out.word_count == 6
    assert out.title_word_count == 3
    assert out.sentence_count == 3
    assert out.char_count == len("One two three. Four five!  Six?")
    assert out.publish_date == datetime(2026, 3, 4, 10, 20, 30, tzinfo=timezone.utc)
    assert (out.shard_id, out.sequence_number) == ("shardId-0", "1")


def test_word_count_handles_whitespace_variants():
    assert word_count("a  b\n\tc ") == 3
    assert word_count("") == 0


def test_bad_records_become_dead_letters_with_reason():
    cases = {
        b"\xff\xfe": "invalid_utf8",
        b"{not json": "invalid_json",
        b"[1,2]": "not_a_json_object",
        json.dumps({k: v for k, v in article().items() if k != "author"}).encode(): "missing_or_non_string_field:author",
        json.dumps(article(content=123)).encode(): "missing_or_non_string_field:content",
        json.dumps(article(content="   ")).encode(): "empty_content",
        json.dumps(article(article_id=" ")).encode(): "empty_article_id",
        json.dumps(article(publish_date="yesterday")).encode(): "invalid_publish_date",
    }
    for raw, reason in cases.items():
        out = enrich_record(rec(raw), "s")
        assert isinstance(out, DeadLetter) and out.reason == reason, (raw, out)


def test_dead_letter_raw_is_truncated():
    out = enrich_record(rec(b"x" * 100_000), "s")
    assert isinstance(out, DeadLetter) and len(out.raw) == 4096


def test_batch_splits_good_and_bad_preserving_order():
    b = Batch("s", [rec(article(article_id="a"), "1"), rec(b"junk", "2"), rec(article(article_id="c"), "3")])
    good, bad = enrich_batch(b)
    assert [g.article_id for g in good] == ["a", "c"]
    assert [d.sequence_number for d in bad] == ["2"]


def test_running_stats_matches_naive_mean():
    vals = [5, 10, 1, 8, 100]
    s = RunningStats(); s.add_all(vals)
    assert s.mean == sum(vals) / len(vals) and (s.min, s.max, s.count) == (1, 100, 5)


def test_running_stats_empty_and_merge():
    assert RunningStats().mean == 0.0
    a, b = RunningStats(), RunningStats()
    a.add_all([1, 2, 3]); b.add_all([10, 20])
    m = a.merge(b)
    assert (m.count, m.mean, m.min, m.max) == (5, 7.2, 1, 20)
    assert a.merge(RunningStats()).mean == 2.0   # merging with empty is a no-op
