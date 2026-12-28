"""Train the CIFAR-10 classifier served by ml_server.

    python ml/prepare_data.py data/
    python ml/train.py --data data/ --epochs 24

The test set is only used for the final report, never to pick a checkpoint.
"""

from __future__ import annotations

import argparse
import io
import json
import random
import sys
import time
from pathlib import Path

import numpy as np
import torch
import torch.nn.functional as F
from PIL import Image, ImageFilter

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "ml_server"))

from model import CLASSES, CifarResNet, normalize  # noqa: E402


def augment(images: torch.Tensor) -> torch.Tensor:
    """Random crop and flip for each image."""
    n = len(images)
    device = images.device
    padded = F.pad(images, (4, 4, 4, 4), mode="reflect")
    rows = torch.randint(0, 9, (n, 1), device=device) + torch.arange(32, device=device)
    cols = torch.randint(0, 9, (n, 1), device=device) + torch.arange(32, device=device)
    flip = torch.rand(n, 1, device=device) < 0.5
    cols = torch.where(flip, cols.flip(1), cols)
    batch = torch.arange(n, device=device).view(n, 1, 1)
    images = padded.permute(0, 2, 3, 1)[batch, rows.unsqueeze(2), cols.unsqueeze(1)]
    return images.permute(0, 3, 1, 2).contiguous()


def camera_view(images: np.ndarray, seed: int = 0) -> np.ndarray:
    """Apply the same blur and JPEG encoding as src/iot_camera."""
    rng = random.Random(seed)
    result = []
    for array in images:
        image = Image.fromarray(array).filter(ImageFilter.GaussianBlur(rng.uniform(0.5, 2.0)))
        buffer = io.BytesIO()
        image.save(buffer, format="JPEG")
        result.append(np.asarray(Image.open(buffer).convert("RGB")))
    return np.stack(result)


@torch.no_grad()
def accuracy(model: torch.nn.Module, images: np.ndarray, labels: np.ndarray, device) -> float:
    model.eval()
    correct = 0
    for start in range(0, len(images), 1000):
        batch = torch.from_numpy(images[start : start + 1000]).to(device)
        logits = model(normalize(batch.permute(0, 3, 1, 2).float() / 255))
        correct += int((logits.argmax(1).cpu().numpy() == labels[start : start + 1000]).sum())
    return correct / len(images)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--epochs", type=int, default=24)
    parser.add_argument("--batch-size", type=int, default=256)
    parser.add_argument("--lr", type=float, default=0.2)
    parser.add_argument("--camera-views", type=int, default=3)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--output", type=Path, default=ROOT / "src" / "ml_server" / "weights")
    args = parser.parse_args()

    random.seed(args.seed)
    torch.manual_seed(args.seed)
    device = torch.device(
        "cuda"
        if torch.cuda.is_available()
        else "mps"
        if torch.backends.mps.is_available()
        else "cpu"
    )
    train, test = np.load(args.data / "train.npz"), np.load(args.data / "test.npz")
    # View 0 is the clean image, the rest went through the camera's blur and JPEG steps.
    # Every batch mixes them: batches of a single kind would skew the batch-norm
    # statistics that are used at inference time.
    views = [train["images"]]
    views += [camera_view(train["images"], seed=1000 + i) for i in range(args.camera_views)]
    images = torch.from_numpy(np.stack(views)).permute(0, 1, 4, 2, 3).to(device)
    count = len(train["images"])
    labels = torch.from_numpy(train["labels"]).to(device)

    model = CifarResNet().to(device)
    optimizer = torch.optim.SGD(
        model.parameters(), lr=args.lr, momentum=0.9, weight_decay=5e-4, nesterov=True
    )
    steps = count // args.batch_size
    scheduler = torch.optim.lr_scheduler.OneCycleLR(
        optimizer, args.lr, total_steps=steps * args.epochs, pct_start=0.2
    )

    for epoch in range(args.epochs):
        model.train()
        started = time.time()
        order = torch.randperm(count, device=device)
        total = torch.zeros((), device=device)
        for step in range(steps):
            index = order[step * args.batch_size : (step + 1) * args.batch_size]
            view = torch.randint(0, len(views), (len(index),), device=device)
            batch = normalize(augment(images[view, index].float() / 255))
            loss = F.cross_entropy(model(batch), labels[index], label_smoothing=0.1)
            optimizer.zero_grad(set_to_none=True)
            loss.backward()
            optimizer.step()
            scheduler.step()
            total += loss.detach()
        print(
            f"epoch {epoch + 1}/{args.epochs} loss {total.item() / steps:.4f} "
            f"({time.time() - started:.0f}s)",
            flush=True,
        )

    report = {
        "model": "CifarResNet (ResNet-20 layout, width 32)",
        "parameters": sum(p.numel() for p in model.parameters()),
        "classes": list(CLASSES),
        "epochs": args.epochs,
        "seed": args.seed,
        "test_accuracy_clean": accuracy(model, test["images"], test["labels"], device),
        "test_accuracy_camera_blur_jpeg": accuracy(
            model, camera_view(test["images"]), test["labels"], device
        ),
    }
    args.output.mkdir(parents=True, exist_ok=True)
    state = {name: tensor.cpu() for name, tensor in model.state_dict().items()}
    torch.save(state, args.output / "cifar_resnet.pt")
    (args.output / "metrics.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
