from collections import Counter

from newsagent2.foamed_sources import balanced_foamed, publisher
from newsagent2.cybermed_digest_store import aggregate_cybermed_digest_inputs


def rows():
    return [{"url": f"https://{host}/{i}", "source": "foamed", "id": str(i), "title": f"Clinical case {i}"}
            for i, host in enumerate(["www.nysora.com", "de.nysora.com"] + ["nysora.com"]*10
                                     + ["litfl.com"]*4 + ["example.org"]*5 + ["emdocs.net"])]


def test_weekly_does_not_clip_before_diversification_or_mutate_input():
    articles = rows()
    result = balanced_foamed(articles, 15)
    assert Counter(map(publisher, result)) == {"nysora.com":5, "litfl.com":4, "example.org":5, "emdocs.net":1}
    assert [int(r["id"]) for r in result] == sorted(int(r["id"]) for r in result)
    assert len(articles) == 22 and result[-1] is articles[-1]
    weekly = aggregate_cybermed_digest_inputs([{"items":{"foamed":articles}}], pubmed_cap=10, foamed_cap=15, deep_dive_cap=4)
    assert Counter(map(publisher, weekly["foamed"])) == Counter(map(publisher, result))


def test_short_and_sparse_editions():
    assert not balanced_foamed(rows(), 0)
    assert len(balanced_foamed(rows()[:10], 15)) == 5
    assert len(balanced_foamed(rows()[:10], 6)) == 2
    assert len(set(map(publisher, balanced_foamed(rows(), 4)))) == 4
    assert len(balanced_foamed(rows(), 1)) == 1
