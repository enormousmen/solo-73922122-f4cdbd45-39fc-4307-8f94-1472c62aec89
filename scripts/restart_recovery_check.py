#!/usr/bin/env python3
"""换基盘中断/重启恢复演练（不依赖 HTTP，直接驱动 BackupStore）。

三个阶段分别在独立进程中运行，模拟真实的「硬退出 -> 重开服务」：

  phase crash   初始化存储 -> 造镜像并提交切换 -> 比对进行到一半时 os._exit 硬退出
  phase recover 新进程重新 init_storage：
                * 上次 comparing 任务必须被标记 failed（基盘未动，可重新提交）
                * 重新提交同一镜像 -> 等 ready -> commit
                * 校验基盘标识与差异块对应同一次切换，然后正常退出
  phase verify  再次以新进程 init_storage：
                * committed 切换保留：baseline / rebase_diff / 任务结果完全一致
                * committed 任务重复 commit 幂等
                * 新基盘首张票纳入 rebase_diff，manifest 写明基盘摘要；确认后差异清空

用法（推荐隔离模式）：
  python3 -I scripts/restart_recovery_check.py --data-dir /tmp/rd --images-dir /tmp/ri \
      --block-count 64 --phase crash
  python3 -I scripts/restart_recovery_check.py ... --phase recover
  python3 -I scripts/restart_recovery_check.py ... --phase verify
或一次性串行跑完三阶段：
  python3 -I scripts/restart_recovery_check.py ... --all
"""
from __future__ import annotations

import argparse
import hashlib
import os
import subprocess
import sys
import time
from pathlib import Path

BLOCK = 4096
HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
# 隔离模式（-I）下 PYTHONPATH 失效，显式补入依赖目录与仓库根。
for extra in ("/tmp/pylibs", str(ROOT)):
    if extra not in sys.path:
        sys.path.insert(0, extra)

from app.main import BackupStore, _sha256_file  # noqa: E402


def make_image(store: BackupStore, images_dir: Path) -> tuple[str, str, list[int]]:
    """以活动盘快照为底，改块 2，产出同尺寸镜像；返回 (文件名, 摘要, 期望差异块)。"""
    images_dir.mkdir(parents=True, exist_ok=True)
    img = images_dir / "rb-recovery.img"
    with open(store.disk_path, "rb") as src, open(img, "wb") as dst:
        dst.write(src.read())
    with open(img, "r+b") as fh:
        fh.seek(2 * BLOCK)
        fh.write(b"RECOVERY-IMAGE-BLOCK2" + b"\xab" * (BLOCK - 22))
    digest = _sha256_file(img)
    return img.name, digest, [2]


def wait_status(store: BackupStore, job_id: str, wanted: str, timeout: float = 30) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        job = store.get_switch_job(job_id)
        if job["status"] == wanted:
            return job
        if job["status"] in ("failed", "canceled"):
            raise AssertionError(f"任务意外进入 {job['status']}: {job.get('error')}")
        time.sleep(0.05)
    raise AssertionError(f"等待 {wanted} 超时，当前 {store.get_switch_job(job_id)['status']}")


def phase_crash(args) -> None:
    store = BackupStore(Path(args.data_dir), Path(args.images_dir), args.block_count)
    store.compare_delay = 0.1  # 放慢比对，确保能在中途硬退出
    store.init_storage()
    # 先制造一个写代次，确认重启后 write_seq 也保留
    store.write_block(5, b"W5" + b"\x00" * (BLOCK - 2))
    name, digest, expect_diff = make_image(store, Path(args.images_dir))
    from pydantic import BaseModel

    class Req(BaseModel):
        image_file: str
        sha256: str

    job = store.submit_switch(Req(image_file=name, sha256=digest))
    job_id = job["job_id"]
    # 等到比对确实开始并产生进度，然后硬退出（模拟断电/ kill -9，无任何清理钩子）
    deadline = time.time() + 10
    while time.time() < deadline:
        cur = store.get_switch_job(job_id)
        if cur["compared_blocks"] > 0:
            print(f"[crash ] 比对进行到 {cur['compared_blocks']}/{cur['total_blocks']}，硬退出 pid={os.getpid()}")
            os._exit(2)
        time.sleep(0.02)
    raise AssertionError("比对一直未产生进度，无法模拟中途崩溃")


def phase_recover(args) -> None:
    store = BackupStore(Path(args.data_dir), Path(args.images_dir), args.block_count)
    store.compare_delay = 0.0
    store.init_storage()
    jobs = store.list_switch_jobs()["jobs"]
    assert len(jobs) == 1, f"应只有 1 个任务，实际 {len(jobs)}"
    crashed = jobs[0]
    assert crashed["status"] == "failed", f"重启后 comparing 任务应转 failed，实际 {crashed['status']}"
    assert store.state["baseline"]["baseline_id"] == "BASE-INITIAL", "崩溃任务不得移动基盘"
    print(f"[recov ] 崩溃任务 {crashed['job_id']} 已标记 failed，原基盘保留")

    img = Path(args.images_dir) / "rb-recovery.img"
    digest = _sha256_file(img)

    from pydantic import BaseModel

    class Req(BaseModel):
        image_file: str
        sha256: str

    job2 = store.submit_switch(Req(image_file=img.name, sha256=digest))
    ready = wait_status(store, job2["job_id"], "ready")
    assert ready["diff_blocks"] == [2], f"差异块应为 [2]，实际 {ready['diff_blocks']}"
    committed = store.commit_switch(job2["job_id"])
    assert committed["status"] == "committed"
    st = store.snapshot_state()
    # 核心不变量：基盘标识与待备差异块来自同一次切换
    assert st["baseline"]["baseline_id"] == job2["job_id"]
    assert st["baseline"]["sha256"] == digest
    assert st["rebase_diff"] == [2]
    assert st["baseline_seq"] == job2["compare_start_seq"]
    print(f"[recov ] 已提交切换 {job2['job_id']}，rebase_diff={st['rebase_diff']}，正常退出")


def phase_verify(args) -> None:
    store = BackupStore(Path(args.data_dir), Path(args.images_dir), args.block_count)
    store.init_storage()
    st = store.snapshot_state()
    committed_jobs = [j for j in st["switch_jobs"].values() if j["status"] == "committed"]
    assert len(committed_jobs) == 1
    job = committed_jobs[0]
    # 已报成功的切换必须保留，且标识/差异块对应同一次结果
    assert st["baseline"]["baseline_id"] == job["job_id"]
    assert st["baseline"]["sha256"] == job["image_sha256"]
    assert st["rebase_diff"] == job["diff_blocks"] == [2]
    print(f"[verify] 重启后 committed 切换保留：baseline={job['job_id']} diff={st['rebase_diff']}")

    # 重复 commit 幂等
    again = store.commit_switch(job["job_id"])
    assert again["status"] == "committed"
    print("[verify] committed 任务重复提交幂等")

    # 新基盘首张票：必须带上 rebase_diff，manifest 写明基盘摘要
    ticket = store.open_ticket()
    assert 2 in ticket["dirty_blocks"], "首张票必须纳入换基差异块 2"
    manifest = json_load(Path(ticket["manifest_path"]))
    assert manifest["baseline"]["sha256"] == job["image_sha256"]
    assert manifest["baseline"]["baseline_id"] == job["job_id"]
    assert manifest["rebase_diff_blocks"] == [2]
    print(f"[verify] 首张票 {ticket['ticket_id']} 纳入差异块并写明基盘摘要")
    store.confirm_ticket(ticket["ticket_id"])
    assert store.snapshot_state()["rebase_diff"] == [], "首次确认后差异块应清空"
    print("[verify] 首次确认后 rebase_diff 清空，恢复演练全部通过")


def json_load(path: Path):
    import json

    return json.loads(path.read_text(encoding="utf-8"))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", required=True)
    ap.add_argument("--images-dir", required=True)
    ap.add_argument("--block-count", type=int, default=64)
    ap.add_argument("--phase", choices=["crash", "recover", "verify"])
    ap.add_argument("--all", action="store_true", help="串行跑完三阶段（后两阶段在子进程）")
    args = ap.parse_args()

    if args.all:
        env = dict(os.environ)
        # 子进程以 -I 运行，依赖路径由脚本内 sys.path 注入
        common = [sys.executable, "-I", str(HERE / "restart_recovery_check.py"),
                  "--data-dir", args.data_dir, "--images-dir", args.images_dir,
                  "--block-count", str(args.block_count)]
        r1 = subprocess.run(common + ["--phase", "crash"], env=env)
        assert r1.returncode == 2, f"crash 阶段应以 2 退出，实际 {r1.returncode}"
        r2 = subprocess.run(common + ["--phase", "recover"], env=env)
        assert r2.returncode == 0
        r3 = subprocess.run(common + ["--phase", "verify"], env=env)
        assert r3.returncode == 0
        print("\nALL RESTART RECOVERY CHECKS PASSED")
        return 0

    {"crash": phase_crash, "recover": phase_recover, "verify": phase_verify}[args.phase](args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
