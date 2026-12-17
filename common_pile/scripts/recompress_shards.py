"""Measure lossless cold copies of local Dolma shards without changing the originals."""

import argparse
import hashlib
import json
import os
import shlex
import shutil
import subprocess
import tempfile
import time
from pathlib import Path


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def run(command, source, destination):
    start = time.monotonic()
    subprocess.run(
        [*command, str(source), str(destination)],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    if destination.is_symlink() or not destination.is_file():
        raise ValueError(f"Missing regular output: {destination.name}")
    return round(time.monotonic() - start, 3)


def measure(source, pack, restore, output_dir=None):
    """Compare the gzip bytes themselves, including filenames and timestamps."""
    if not source.name.endswith((".jsonl.gz", ".json.gz")):
        raise ValueError(f"Expected a gzipped JSON shard: {source}")
    target = output_dir / (source.name + ".archive") if output_dir else None
    if target is not None and os.path.lexists(target):
        raise FileExistsError(target)
    if not source.is_file():
        raise ValueError(f"Expected a regular file: {source}")
    original = sha256(source)
    size = source.stat().st_size
    # Give the compressor a disposable copy. Some tools remove their input.
    with tempfile.TemporaryDirectory(dir=output_dir) as tmp:
        working = Path(tmp) / source.name
        archive = Path(tmp) / "shard.archive"
        recovered = Path(tmp) / "restored.gz"
        shutil.copyfile(source, working)
        pack_seconds = run(pack, working, archive)
        packed = archive.stat().st_size
        archive_sha = sha256(archive)
        restore_seconds = run(restore, archive, recovered)
        if recovered.stat().st_size != size or sha256(recovered) != original:
            raise ValueError(f"Restored gzip differs from {source.name}")
        if (
            not archive.is_file()
            or archive.is_symlink()
            or sha256(archive) != archive_sha
        ):
            raise ValueError("Restore did not preserve the archive")
        if sha256(source) != original:
            raise ValueError(f"Source changed: {source.name}")
        saved = target is not None and packed < size
        if saved:
            # A same-filesystem link fails if another job won the race.
            os.link(archive, target)
    return {
        "shard": source.name,
        "gzip_sha256": original,
        "archive_sha256": archive_sha,
        "gzip_bytes": size,
        "archive_bytes": packed,
        "bytes_saved": size - packed,
        "pack_seconds": pack_seconds,
        "restore_seconds": restore_seconds,
        "saved": saved,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("shards", type=Path, nargs="+")
    parser.add_argument("--pack", type=shlex.split, required=True)
    parser.add_argument("--restore", type=shlex.split, required=True)
    parser.add_argument(
        "--output-dir", type=Path, help="Keep only verified, smaller copies here"
    )
    args = parser.parse_args()
    if not args.pack or not args.restore:
        parser.error("Both commands must be nonempty")
    if args.output_dir:
        args.output_dir.mkdir(exist_ok=True, parents=True)
    for shard in args.shards:
        result = measure(shard, args.pack, args.restore, args.output_dir)
        print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
