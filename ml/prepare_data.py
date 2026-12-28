"""Download CIFAR-10, verify it, and convert it to .npz files.

Usage: python ml/prepare_data.py OUTPUT_DIR [--test-only]
"""

from __future__ import annotations

import argparse
import hashlib
import io
import pickle
import tarfile
import urllib.request
from pathlib import Path

import numpy as np

URL = "https://www.cs.toronto.edu/~kriz/cifar-10-python.tar.gz"
SHA256 = "6d958be074577803d12ecdefd02955f39262c83c16fe9348329d7fe0b5c001ce"


def read_batches(archive: tarfile.TarFile, names: list[str]) -> tuple[np.ndarray, np.ndarray]:
    images, labels = [], []
    for name in names:
        member = archive.extractfile(f"cifar-10-batches-py/{name}")
        # The archive's checksum is verified before anything is unpickled.
        batch = pickle.load(member, encoding="bytes")  # noqa: S301
        images.append(batch[b"data"].reshape(-1, 3, 32, 32).transpose(0, 2, 3, 1))
        labels.extend(batch[b"labels"])
    return np.concatenate(images), np.array(labels, dtype=np.int64)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--test-only", action="store_true")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)

    with urllib.request.urlopen(URL, timeout=60) as response:  # noqa: S310
        data = response.read()
    digest = hashlib.sha256(data).hexdigest()
    if digest != SHA256:
        raise SystemExit(f"CIFAR-10 checksum mismatch: {digest}")

    with tarfile.open(fileobj=io.BytesIO(data)) as archive:
        splits = {"test": ["test_batch"]}
        if not args.test_only:
            splits["train"] = [f"data_batch_{i}" for i in range(1, 6)]
        for split, names in splits.items():
            images, labels = read_batches(archive, names)
            np.savez_compressed(args.output / f"{split}.npz", images=images, labels=labels)
            print(f"{split}: {len(images)} images")


if __name__ == "__main__":
    main()
