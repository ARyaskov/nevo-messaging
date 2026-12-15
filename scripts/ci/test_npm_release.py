import base64
import hashlib
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

import npm_release as release


class ReleaseTests(unittest.TestCase):
    def test_tag_must_match_version_and_prereleases_never_use_latest(self):
        for tag in ("1.2.3", "v1.2.3"):
            self.assertEqual(release.channel_for("1.2.3", tag, False), "latest")
        for prerelease in (True, False):
            self.assertEqual(release.channel_for("1.2.3-rc.2", "v1.2.3-rc.2", prerelease), "next")
        for tag in ("v1.2.4", "latest", "v1.2.3\n", "v1.2.3+build"):
            with self.assertRaises(ValueError):
                release.channel_for("1.2.3", tag, False)
        with self.assertRaises(ValueError):
            release.channel_for("1.2.3", "1.2.3", True)

    def test_archive_must_contain_the_expected_package_and_entry_points(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "package.tgz"

            def pack(name=release.PACKAGE, version="1.2.3-rc.1", include_cli=True):
                manifest = {
                    "name": name, "version": version,
                    "repository": {"url": release.REPOSITORY},
                    "main": "dist/index.js", "types": "dist/index.d.ts",
                    "bin": {"nevo-gen": "dist/cli/gen-service.js"},
                }
                members = {
                    "package.json": json.dumps(manifest).encode(),
                    "dist/index.js": b"exports", "dist/index.d.ts": b"types",
                    "dist/devtools-ui/public/app.js": b"script",
                    "dist/devtools-ui/public/app.css": b"style",
                    "dist/devtools-ui/public/index.html": b"page",
                }
                if include_cli:
                    members["dist/cli/gen-service.js"] = b"cli"
                with tarfile.open(path, "w:gz") as tar:
                    for filename, data in members.items():
                        info = tarfile.TarInfo("package/" + filename)
                        info.size = len(data)
                        tar.addfile(info, io.BytesIO(data))

            pack()
            self.assertEqual(release.check_archive(path), "1.2.3-rc.1")
            for options in ({"name": "other"}, {"include_cli": False}, {"version": "01.2.3"}, {"version": "1.2.3-01"}):
                pack(**options)
                with self.assertRaises(ValueError):
                    release.check_archive(path)

    @patch("npm_release.urlopen")
    def test_only_an_absent_version_allows_publication(self, fetch):
        for status in (403, 429, 500):
            fetch.side_effect = HTTPError("registry", status, "Unavailable", {}, None)
            with self.assertRaises(HTTPError):
                release.should_publish("1.2.3", b"archive")
        fetch.side_effect = HTTPError("registry", 404, "Not found", {}, None)
        self.assertTrue(release.should_publish("1.2.3", b"archive"))
        fetch.assert_called_with("https://registry.npmjs.org/@riaskov%2Fnevo-messaging/1.2.3", timeout=20)

    @patch("npm_release.urlopen")
    def test_repeated_events_require_identical_bytes(self, fetch):
        digest = base64.b64encode(hashlib.sha512(b"archive").digest()).decode()
        metadata = json.dumps({"dist": {"integrity": "sha512-" + digest}})
        fetch.side_effect = lambda *args, **kwargs: io.StringIO(metadata)
        self.assertFalse(release.should_publish("1.2.3", b"archive"))
        with self.assertRaises(ValueError):
            release.should_publish("1.2.3", b"changed")

    @patch("npm_release.urlopen")
    def test_publication_waits_for_the_exact_archive_after_registry_lag(self, fetch):
        digest = base64.b64encode(hashlib.sha512(b"archive").digest()).decode()
        metadata = json.dumps({"dist": {"integrity": "sha512-" + digest}})
        fetch.side_effect = [
            HTTPError("registry", 404, "Processing", {}, None),
            io.StringIO(metadata),
            io.StringIO(metadata),
        ]
        with patch("time.sleep") as sleep:
            release.wait_for_publication("1.2.3", b"archive")
            sleep.assert_called_once()
        self.assertFalse(release.should_publish("1.2.3", b"archive"))

    @patch("npm_release.urlopen")
    def test_publication_wait_is_bounded_and_never_accepts_a_mismatch(self, fetch):
        fetch.side_effect = HTTPError("registry", 404, "Processing", {}, None)
        with self.assertRaises(TimeoutError):
            release.wait_for_publication("1.2.3", b"archive", timeout=0)
        fetch.side_effect = [io.StringIO('{"dist":{"integrity":"sha512-other"}}')]
        with self.assertRaisesRegex(ValueError, "different bytes"):
            release.wait_for_publication("1.2.3", b"archive")
