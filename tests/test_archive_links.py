"""Offline checks for optional Europe PMC enrichment of the public JSON export."""
from contextlib import redirect_stdout, redirect_stderr
from copy import deepcopy
import importlib.util
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

spec = importlib.util.spec_from_file_location("archive_links", Path(__file__).resolve().parents[1]
                                              / "tools/enrich_archive_links.py")
links = importlib.util.module_from_spec(spec)
spec.loader.exec_module(links)


def paper(n, **overrides):
    return {"id": str(n), "kind": "rct", "title": "Trial", "journal": "Journal", "areas": [],
            "added": "2026-03-01", "date": "2026", "top": False, "doi": "10.1234/abc",
            "free": "", **overrides}


def archive(*items):
    return {"version": 1, "asOf": "2026-03-01", "papers": list(items)}


def record(n, **overrides):
    pmc = "PMC" + str(n)
    return {"id": str(n), "source": "MED", "pmid": str(n), "pmcid": pmc, "doi": "10.1234/ABC",
            "title": "Trial", "pubType": "journal article", "inPMC": "Y", "inEPMC": "Y",
            "isOpenAccess": "Y", "fullTextIdList": {"fullTextId": [pmc]}, **overrides}


class LinkTests(unittest.TestCase):
    def test_numeric_only_request_and_free_only_write(self):
        data = archive(paper(1), paper(2, doi=""), paper(3, free=links.BASE+"PMC3/"),
                       paper("4 OR 5"), paper("٠١"), paper(6, kind="notice", related=["7"], doi=""),
                       paper(7), paper(8), paper(9, doi="10.1234/no"))
        data.update(blockedPmids=["8"], blockedDois=["10.1234/NO"])
        expected = deepcopy(data)
        for p in expected["papers"][:2]:
            p["free"] = links.BASE + "PMC" + p["id"] + "/"
        with tempfile.TemporaryDirectory() as folder, patch.object(links.http.client, "HTTPSConnection") as tls:
            path = Path(folder) / "archive.json"
            path.write_text(json.dumps(data))
            conn = tls.return_value
            resp = conn.getresponse.return_value.__enter__.return_value
            resp.status = 200
            resp.headers.get_content_type.return_value = "application/json"
            payload = {"hitCount": 2, "resultList": {"result": [record(2), record(1)]}}
            resp.read1.side_effect = [json.dumps(payload).encode(), b""]
            links.main(path)
            self.assertEqual(json.loads(path.read_text()), expected)
            self.assertEqual(tls.call_args.args, ("www.ebi.ac.uk",))
            method, url = conn.request.call_args.args
            self.assertEqual(method, "GET")
            self.assertEqual(urlsplit(url).path, "/europepmc/webservices/rest/search")
            self.assertEqual(parse_qs(urlsplit(url).query)["query"], [
                "SRC:MED AND IN_PMC:y AND OPEN_ACCESS:y AND (EXT_ID:1 OR EXT_ID:2)"])
            self.assertEqual(conn.request.call_count, 1)
            links.main(path)
            self.assertEqual(conn.request.call_count, 1)

    def test_mismatch_ambiguity_unconfirmed_access_or_notice_never_link(self):
        for changes in ({"source": "PMC"}, {"id": "2"}, {"pmid": "2"}, {"doi": "10.1234/other"},
                        {"doi": ""}, {"pmcid": "PMC1/evil"}, {"pmcid": "PMC0"}, {"inPMC": "N"},
                        {"isOpenAccess": "N"}, {"inEPMC": "N"}, {"embargoDate": "2027-01-01"},
                        {"fullTextIdList": {"fullTextId": ["PMC1", "PMC2"]}},
                        {"title": "Expression of concern: Trial"}, {"pubType": "retracted publication"},
                        {"pubType": "published erratum"}, {"isRetracted": "Y"}):
            with self.subTest(changes=changes), patch.object(links, "_search", return_value=[record(1, **changes)]):
                self.assertEqual(links.enrich(archive(paper(1))), 0)
        with patch.object(links, "_search", return_value=[record(1), record(1, pmcid="PMC2")]):
            self.assertEqual(links.enrich(archive(paper(1))), 0)
        with patch.object(links, "BATCH", 1), patch.object(links, "_search", side_effect=[
            [record(1)], [record(2, pmcid="PMC1", fullTextIdList={"fullTextId": ["PMC1"]})]
        ]):
            self.assertEqual(links.enrich(archive(paper(1), paper(2))), 0)

    def test_request_ceiling_priority_and_time_budget(self):
        data = archive(*(paper(i, top=(i == 1301)) for i in range(1, 1302)))
        with patch.object(links, "_search", return_value=[]) as search:
            links.enrich(data)
            self.assertEqual(search.call_count, 12)
            self.assertTrue(all(len(c.args[0]) == 100 for c in search.call_args_list))
            self.assertEqual(search.call_args_list[0].args[0][0], "1301")
        with patch.object(links, "SECONDS", 0), patch.object(links, "_search") as search:
            self.assertEqual(links.enrich(data), 0)
            search.assert_not_called()

    def test_redirect_timeout_malformed_and_oversize_never_write_or_log(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(links.http.client, "HTTPSConnection") as tls:
            path = Path(folder) / "archive.json"
            raw = json.dumps(archive(paper(1)))
            path.write_text(raw)
            conn = tls.return_value
            resp = conn.getresponse.return_value.__enter__.return_value
            resp.headers.get_content_type.return_value = "application/json"
            output = io.StringIO()
            for status, body in [(302, b""), (429, b""), (200, TimeoutError("do not log")),
                                 (200, b"private"), (200, b"x" * (links.MAX_BYTES+1))]:
                with self.subTest(status=status), redirect_stdout(output), redirect_stderr(output):
                    resp.status = status
                    resp.read1.side_effect = [body, b""]
                    links.main(path)
                    self.assertEqual(path.read_text(), raw)
                    self.assertEqual(conn.request.call_count, 1)
                    conn.reset_mock()
            self.assertEqual(output.getvalue(), "")

    def test_slow_batch_does_not_hide_older_papers_but_refusals_stop(self):
        for failure, linked in [(TimeoutError(), 2), (ValueError(), 1), (OSError(), 1)]:
            papers = archive(paper(1), paper(2), paper(3))
            progress = links.Counter()
            with patch.object(links, "BATCH", 1), patch.object(links, "_search", side_effect=[
                [record(1)], failure, [record(3)]
            ]) as search:
                self.assertEqual(links.enrich(papers, progress=progress), linked)
                self.assertEqual(search.call_count, linked + 1)
                self.assertEqual(progress["checked"], linked)
                self.assertEqual(progress["timeouts"], linked - 1)
                self.assertEqual(progress["stopped"], 2 - linked)
                self.assertEqual(papers["papers"][1]["free"], "")
                self.assertEqual(bool(papers["papers"][2]["free"]), linked == 2)

    def test_no_state_or_unsanitized_inputs(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(links, "_search") as search:
            for name in ("state/archive.json", "daily.json", "archive.json"):
                path = Path(folder)/name
                path.parent.mkdir(exist_ok=True)
                payload = archive(paper(1, abstract="private")) if name == "archive.json" else archive(paper(1))
                path.write_text(json.dumps(payload))
                links.main(path)
            search.assert_not_called()


if __name__ == "__main__":
    unittest.main()
