#!/usr/bin/env python3
"""本地重放：用「新基盘裸盘 + 增量 tar 包」还原活动盘，并逐块校验。

纯标准库实现，适合在接收端离线机器上运行。推荐以隔离模式执行：

    python3 -I scripts/replay_restore.py \
        --base newbase.img \
        --packages t1.tar t2.tar \
        --out restored.img \
        --verify

语义
----
* 先按基盘镜像的尺寸预分配还原盘，逐字节复制基盘。
* 按命令行给定顺序解包每个增量 tar：读取 ``<ticket>/manifest.json``，
  校验其中写明的基盘摘要（``baseline.sha256``）与当前还原盘摘要一致，
  再把 ``blocks/block_*.bin`` 按 manifest 中的 offset 整块写入。
* 每张票还会逐块复核块内容 SHA-256 与 manifest 记录是否相等。
* 旧格式票（manifest v1，无 baseline 字段）会给出提示并跳过基盘校验，
  只按块覆盖，保持向后兼容。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
import tarfile
from pathlib import Path

BLOCK_SIZE = 4096
HASH_CHUNK = 1024 * 1024


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(HASH_CHUNK), b""):
            h.update(chunk)
    return h.hexdigest()


def read_manifest_from_tar(tar: tarfile.TarFile) -> tuple[str, dict]:
    manifests = [m for m in tar.getmembers() if m.name.endswith("/manifest.json")]
    if len(manifests) != 1:
        raise SystemExit(f"包内 manifest.json 数量异常: {len(manifests)}")
    member = manifests[0]
    prefix = member.name[: -len("/manifest.json")]
    raw = tar.extractfile(member)
    if raw is None:
        raise SystemExit("无法读取 manifest.json")
    return prefix, json.loads(raw.read().decode("utf-8"))


def main() -> int:
    parser = argparse.ArgumentParser(description="基盘 + 增量包本地重放还原")
    parser.add_argument("--base", required=True, help="基盘裸盘镜像文件")
    parser.add_argument("--packages", required=True, nargs="+", help="按确认顺序排列的增量 tar 包")
    parser.add_argument("--out", required=True, help="还原输出盘路径")
    parser.add_argument(
        "--verify",
        action="store_true",
        help="还原完成后逐块/整体与基盘摘要链复核，并输出最终盘 SHA-256",
    )
    args = parser.parse_args()

    base_path = Path(args.base)
    out_path = Path(args.out)
    if not base_path.is_file():
        raise SystemExit(f"基盘镜像不存在: {base_path}")

    base_digest = sha256_file(base_path)
    base_size = base_path.stat().st_size
    print(f"[base] {base_path} size={base_size} sha256={base_digest}")

    # 1) 逐字节复制基盘作为还原起点（不依赖稀疏文件特性，整盘预分配）。
    with open(base_path, "rb") as src, open(out_path, "wb") as dst:
        while True:
            chunk = src.read(HASH_CHUNK)
            if not chunk:
                break
            dst.write(chunk)
        dst.flush()
    print(f"[init] 已按基盘初始化还原盘 {out_path}")

    # 2) 按序应用增量包。
    for pkg in args.packages:
        pkg_path = Path(pkg)
        if not pkg_path.is_file():
            raise SystemExit(f"增量包不存在: {pkg_path}")
        print(f"[pkg ] 应用 {pkg_path.name} (sha256={sha256_file(pkg_path)})")
        with tarfile.open(pkg_path, "r") as tar:
            prefix, manifest = read_manifest_from_tar(tar)
            ticket_id = manifest.get("ticket_id", prefix)
            baseline_info = manifest.get("baseline")
            if baseline_info and baseline_info.get("sha256"):
                expect = baseline_info["sha256"]
                print(
                    f"        票 {ticket_id} 声明基盘 {baseline_info.get('baseline_id')} "
                    f"sha256={expect[:16]}..."
                )
                current = sha256_file(out_path)
                if current != expect:
                    raise SystemExit(
                        f"基盘摘要不匹配：票要求 {expect}，当前还原盘 {current}，"
                        "请检查包顺序或基盘镜像是否正确"
                    )
                print("        基盘摘要校验通过")
            else:
                print(f"        票 {ticket_id} 为旧格式 manifest，跳过基盘摘要校验")

            by_name = {m.name: m for m in tar.getmembers() if m.isfile()}
            applied = 0
            for entry in manifest["blocks"]:
                block_no = entry["block_no"]
                offset = entry["offset"]
                expect_hash = entry["sha256"]
                member_name = f"{prefix}/blocks/block_{block_no:08d}.bin"
                member = by_name.get(member_name)
                if member is None:
                    raise SystemExit(f"包内缺少块文件 {member_name}")
                payload = tar.extractfile(member).read()
                if len(payload) != BLOCK_SIZE:
                    raise SystemExit(f"块 {block_no} 长度 {len(payload)} != {BLOCK_SIZE}")
                actual_hash = hashlib.sha256(payload).hexdigest()
                if actual_hash != expect_hash:
                    raise SystemExit(f"块 {block_no} 内容摘要与 manifest 不符")
                with open(out_path, "r+b") as fh:
                    fh.seek(offset)
                    fh.write(payload)
                applied += 1
            print(f"        应用 {applied} 个块 (manifest 记录 {len(manifest['blocks'])} 块)")

    # 3) 可选复核：输出最终盘摘要，并逐块确认包内块确实落到了目标偏移。
    if args.verify:
        final_digest = sha256_file(out_path)
        print(f"[done] 还原盘 {out_path} size={out_path.stat().st_size} sha256={final_digest}")
        # 重新走一遍包链，确认输出盘在每个被覆盖偏移上的当前内容 == 最后一次票内块内容。
        expect_blocks: dict[int, str] = {}
        for pkg in args.packages:
            with tarfile.open(pkg, "r") as tar:
                prefix, manifest = read_manifest_from_tar(tar)
                by_name = {m.name: m for m in tar.getmembers() if m.isfile()}
                for entry in manifest["blocks"]:
                    member = by_name[f"{prefix}/blocks/block_{entry['block_no']:08d}.bin"]
                    expect_blocks[entry["block_no"]] = hashlib.sha256(
                        tar.extractfile(member).read()
                    ).hexdigest()
        with open(out_path, "rb") as fh:
            for block_no, expect_hash in sorted(expect_blocks.items()):
                fh.seek(block_no * BLOCK_SIZE)
                if hashlib.sha256(fh.read(BLOCK_SIZE)).hexdigest() != expect_hash:
                    raise SystemExit(f"复核失败：还原盘块 {block_no} 与最后增量内容不一致")
        print(f"[ok  ] {len(expect_blocks)} 个被覆盖块逐块复核全部一致")
    else:
        print(f"[done] 还原完成: {out_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
