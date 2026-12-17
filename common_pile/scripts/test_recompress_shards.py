"""Run with python -m unittest common_pile.scripts.test_recompress_shards."""

import gzip
import sys
import tempfile
import unittest
from pathlib import Path

from common_pile.scripts.recompress_shards import measure


class TestColdCopies(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.source = self.root / "part 1.jsonl.gz"
        self.data = gzip.compress(b'{"text":"x"}\n', mtime=5)
        self.source.write_bytes(self.data)
        # Construct deterministic command fixtures without a codec dependency.
        self.pack = self.command("dst.write_bytes(b'x')")
        self.restore = self.command(f"dst.write_bytes({self.data!r})")

    @staticmethod
    def command(code):
        return [
            sys.executable,
            "-c",
            "import pathlib, sys; src, dst = map(pathlib.Path, sys.argv[1:]); " + code,
        ]

    def test_save_once(self):
        report = measure(self.source, self.pack, self.restore, self.root)
        self.assertTrue(report["saved"])
        self.assertEqual(report["bytes_saved"], len(self.data) - 1)
        self.assertEqual(self.source.read_bytes(), self.data)
        with self.assertRaises(FileExistsError):
            measure(self.source, self.pack, self.restore, self.root)

    def test_measure_only_and_growth(self):
        self.assertFalse(measure(self.source, self.pack, self.restore)["saved"])
        pack = self.command("dst.write_bytes(src.read_bytes() + b'x')")
        report = measure(self.source, pack, self.restore, self.root)
        self.assertEqual(report["bytes_saved"], -1)
        self.assertFalse(report["saved"])
        self.assertEqual(list(self.root.iterdir()), [self.source])

    def test_changed_gzip_timestamp(self):
        other = gzip.compress(gzip.decompress(self.data), mtime=6)
        restore = self.command(f"dst.write_bytes({other!r})")
        with self.assertRaisesRegex(ValueError, "Restored gzip differs"):
            measure(self.source, self.pack, restore, self.root)
        self.assertEqual(list(self.root.iterdir()), [self.source])


if __name__ == "__main__":
    unittest.main()
