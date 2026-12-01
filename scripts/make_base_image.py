#!/usr/bin/env python3
"""生成一份与服务端同尺寸的裸盘镜像（模拟接收端线下拿到的完整盘）。

纯标准库，两种模式：

1. 从运行中的服务拉取当前活动盘（逐块 GET，避免直接读盘文件与写入竞争）：
       python3 -I scripts/make_base_image.py --api http://127.0.0.1:8000 --out images/newbase.img
2. 本地按可识别图案生成 N 块盘，并可覆盖若干块：
       python3 -I scripts/make_base_image.py --blocks 256 --out images/newbase.img \\
           --set 3:tag3 --set 9:tag9

配套子命令可对已有镜像做「单块破坏」用于核验失败演练：
       python3 -I scripts/make_base_image.py --corrupt images/newbase.img --block 7
"""
from __future__ import annotations

import argparse
import hashlib
import sys
import urllib.request
from pathlib import Path

BLOCK_SIZE = 4096
PATTERN = b"NEW-BASE-IMAGE\x00"


def patterned_block(block_no: int, tag: bytes | None = None) -> bytes:
    if tag is not None:
        head = tag[:8].ljust(8, b"-")
        return head + (tag * ((BLOCK_SIZE - 8) // len(tag) + 1))[: BLOCK_SIZE - 8]
    head = block_no.to_bytes(4, "little")
    return head + (PATTERN * ((BLOCK_SIZE - 4) // len(PATTERN) + 1))[: BLOCK_SIZE - 4]


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def build_pattern(blocks: int, out: Path, overrides: dict[int, bytes]) -> None:
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "wb") as fh:
        for no in range(blocks):
            fh.write(patterned_block(no, overrides.get(no)))
        fh.flush()
    print(f"wrote {out} blocks={blocks} sha256={sha256_file(out)}")


def build_from_api(api: str, out: Path) -> None:
    base = api.rstrip("/")
    with urllib.request.urlopen(f"{base}/health", timeout=10) as resp:
        import json

        health = json.loads(resp.read().decode())
    blocks = health["block_count"]
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "wb") as fh:
        for no in range(blocks):
            with urllib.request.urlopen(f"{base}/disk/blocks/{no}", timeout=30) as resp:
                data = resp.read()
            if len(data) != BLOCK_SIZE:
                raise SystemExit(f"块 {no} 长度异常: {len(data)}")
            fh.write(data)
        fh.flush()
    print(f"wrote {out} blocks={blocks} (from {api}) sha256={sha256_file(out)}")


def corrupt(path: Path, block_no: int) -> None:
    with open(path, "r+b") as fh:
        fh.seek(block_no * BLOCK_SIZE)
        original = fh.read(BLOCK_SIZE)
        if len(original) != BLOCK_SIZE:
            raise SystemExit(f"块 {block_no} 越界或盘长度异常")
        fh.seek(block_no * BLOCK_SIZE)
        fh.write(patterned_block(block_no, b"CORRUPT!"))
        fh.flush()
    print(f"corrupted block {block_no} in {path}; new sha256={sha256_file(path)}")


def main() -> int:
    parser = argparse.ArgumentParser(description="生成/破坏同尺寸裸盘镜像")
    parser.add_argument("--api", help="从该 API 地址逐块拉取活动盘内容")
    parser.add_argument("--blocks", type=int, default=256, help="图案模式的块数")
    parser.add_argument("--out", help="输出镜像路径")
    parser.add_argument(
        "--set",
        action="append",
        default=[],
        metavar="BLOCK:TAG",
        help="图案模式下覆盖块内容，可重复，如 --set 3:hello",
    )
    parser.add_argument("--corrupt", help="对该镜像的指定块做破坏（配合 --block）")
    parser.add_argument("--block", type=int, help="--corrupt 的目标块号")
    args = parser.parse_args()

    if args.corrupt:
        if args.block is None:
            raise SystemExit("--corrupt 需要配合 --block")
        corrupt(Path(args.corrupt), args.block)
        return 0

    if not args.out:
        raise SystemExit("需要 --out")
    overrides: dict[int, bytes] = {}
    for item in args.set:
        raw_no, _, tag = item.partition(":")
        overrides[int(raw_no)] = tag.encode()
    if args.api:
        build_from_api(args.api, Path(args.out))
    else:
        build_pattern(args.blocks, Path(args.out), overrides)
    return 0


if __name__ == "__main__":
    sys.exit(main())
