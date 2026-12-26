"""
Unit tests for the pure-Python parts of loader_bls_data.py -- the link
parsing and the new/updated/skipped save logic. No network, no Spark.

Run with: pytest tests/ -v
"""

from unittest.mock import patch, MagicMock

import loader_bls_data as b


# a small fake of the Apache-style index pages BLS serves
SAMPLE_HTML = """
<html><body>
<a href="/pub/time.series/pr/">[To Parent Directory]</a>
<a href="?C=N;O=D">Name</a>
<a href="/pub/time.series/pr/pr.class">pr.class</a>
<a href="/pub/time.series/pr/pr.data.0.Current">pr.data.0.Current</a>
<a href="/pub/time.series/pr/pr.series">pr.series</a>
<a href="/pub/time.series/pr/sub/">sub/</a>
</body></html>
"""


def _mock_response(html):
    resp = MagicMock()
    resp.text = html
    resp.raise_for_status = MagicMock()
    return resp


class TestListFolderContents:
    def test_files_and_folders_are_split_correctly(self):
        with patch.object(b.requests, "get", return_value=_mock_response(SAMPLE_HTML)):
            files, folders = b.list_folder_contents("/pub/time.series/pr/")
        assert files == [
            "/pub/time.series/pr/pr.class",
            "/pub/time.series/pr/pr.data.0.Current",
            "/pub/time.series/pr/pr.series",
        ]
        # the sub-folder goes to the folder list, to be recursed into
        assert folders == ["/pub/time.series/pr/sub/"]

    def test_parent_directory_and_query_links_are_ignored(self):
        with patch.object(b.requests, "get", return_value=_mock_response(SAMPLE_HTML)):
            files, folders = b.list_folder_contents("/pub/time.series/pr/")
        everything = files + folders
        assert "/pub/time.series/pr/" not in everything  # parent directory
        assert "?C=N;O=D" not in everything  # sort/query links

    def test_uppercase_href_tags_are_found_too(self):
        html = '<A HREF="/pub/time.series/pr/pr.series">pr.series</A>'
        with patch.object(b.requests, "get", return_value=_mock_response(html)):
            files, folders = b.list_folder_contents("/pub/time.series/pr/")
        assert files == ["/pub/time.series/pr/pr.series"]


class TestSaveIfChanged:
    def test_missing_file_is_new(self, tmp_path):
        path = str(tmp_path / "pr.series")
        assert b.save_if_changed(b"some bytes", path) == "new"
        assert (tmp_path / "pr.series").read_bytes() == b"some bytes"

    def test_identical_file_is_skipped(self, tmp_path):
        path = tmp_path / "pr.series"
        path.write_bytes(b"same")
        assert b.save_if_changed(b"same", str(path)) == "skipped"
        assert path.read_bytes() == b"same"

    def test_changed_file_is_updated(self, tmp_path):
        path = tmp_path / "pr.data.0.Current"
        path.write_bytes(b"old contents")
        assert b.save_if_changed(b"new contents", str(path)) == "updated"
        assert path.read_bytes() == b"new contents"

    def test_missing_folders_are_created(self, tmp_path):
        path = str(tmp_path / "sub" / "deeper" / "pr.series")
        assert b.save_if_changed(b"x", path) == "new"
        assert (tmp_path / "sub" / "deeper" / "pr.series").exists()
