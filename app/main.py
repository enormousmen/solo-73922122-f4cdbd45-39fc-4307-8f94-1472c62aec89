"""单盘增量备份 API（支持换基盘 / rebase）。

设计要点
========
* 盘是本地文件 ``data/disk.img``，按 4 KiB 整块编号（0 起），只接受整块读写。
* 维护一份持久化状态 ``data/state.json``：
    - ``write_seq``：每次成功写块推进的单调写代次。
    - ``baseline``：当前基盘标识（id / 镜像文件名 / SHA-256 / 切换代次）。
    - ``baseline_seq``：上一份「已确认」备份的开单时刻（初始基盘为 0，
      换基盘后为该次切换的比对起始代次）。
    - ``dirty[block_no]``：块最后被写的代次。
    - ``rebase_diff``：换基盘时比对出的差异块号；新基盘下首次确认前，
      开单必须把这些块与新脏块一并纳入，确认后清空。
* 开单（ticket）时对每个待备份块做 copy-on-write 快照：把开单瞬间的块内容
  复制到 ``data/tickets/<id>/blocks/``，之后盘怎么改写都不影响这份增量。
* 同一时刻至多存在一张 pending 票；确认推进基线，放弃则基线不动。
* **换基盘（rebase）**：接收端线下拿到一份完整裸盘镜像，放在服务端只读目录
  ``IMAGES_DIR``（容器内 ``/images``，只读挂载）。值班员凭「文件名 + SHA-256」
  提交切换任务：
    1. 提交时先做镜像核验（存在性、同尺寸、SHA-256），失败直接拒绝，原基盘不动。
    2. 核验通过后后台线程逐块比对镜像与活动盘，**不持全局锁**，期间照常读写盘、
       照常开备份单；任务进度落盘，可查询。
    3. 提交切换（commit）时若仍有待确认单则拒绝（409），原基盘保留；
       commit 不复制活动盘，只把新基盘标识与差异块集合**一次性原子写入**状态文件。
    4. 切换时刻定义为「比对起始时刻」（代次 ``compare_start_seq``）。新基盘下
       首次确认前，每张票的块集合为
       ``rebase_diff ∪ {脏块 seq > compare_start_seq}``——恰好是切换时与基盘
       不同的块，加上切换之后写过的块；块内容取开单瞬间的值（COW 快照）。
    5. 中断重启：比对中的任务标记 failed 可重新提交；ready 任务仍可 commit；
       已 committed 的切换随原子状态保留，基盘标识与差异块永远对应同一次切换。
* 所有改状态的路径都在同一把 RLock 的短临界区内完成；FastAPI 的同步端点在线程池
  运行，因此比对/打包/下载/开单期间其他写请求仍然可以继续被处理。
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import tarfile
import threading
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

BLOCK_SIZE = 4096
DEFAULT_BLOCK_COUNT = 256  # 默认 1 MiB 小盘，可用环境变量 BLOCK_COUNT 覆盖
TICKET_PREFIX = "BK"
SWITCH_PREFIX = "RB"
PROGRESS_PERSIST_EVERY = 32  # 比对期间每多少块落一次进度
HASH_CHUNK = 1024 * 1024


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(HASH_CHUNK), b""):
            h.update(chunk)
    return h.hexdigest()


def _sha256_of_block_list(block_nos: list[int]) -> str:
    """差异块集合的确定性摘要：排序后的块号清单摘要。"""
    h = hashlib.sha256()
    for no in sorted(block_nos):
        h.update(f"{no}\n".encode("ascii"))
    return h.hexdigest()


class SwitchRequest(BaseModel):
    image_file: str = Field(..., description="只读镜像目录下的裸盘镜像文件名")
    sha256: str = Field(..., description="镜像文件的 SHA-256（十六进制）")


class BackupStore:
    """封装盘文件、状态文件、备份单快照与换基盘任务的全部持久化操作。"""

    def __init__(self, data_dir: Path, images_dir: Path, block_count: int) -> None:
        self.data_dir = data_dir
        self.tickets_dir = data_dir / "tickets"
        self.disk_path = data_dir / "disk.img"
        self.state_path = data_dir / "state.json"
        self.images_dir = images_dir
        self.block_count = block_count
        # 演示/演练用：每个块比对后的间隔（秒），默认 0；让小盘也能看清「边比对边写盘」。
        self.compare_delay = float(os.environ.get("COMPARE_DELAY_SECONDS", "0") or 0)
        # 保护全部内存状态与状态文件写入；盘文件的定位读/写本身原子，无需跨锁持有。
        self.lock = threading.RLock()
        # 每张票打包时单独上锁，避免并发打包重复劳动，也不阻塞写盘。
        self._package_locks: dict[str, threading.Lock] = {}
        self.state: dict[str, Any] = {}

    # ------------------------------------------------------------------ 初始化
    def init_storage(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.tickets_dir.mkdir(parents=True, exist_ok=True)
        self.images_dir.mkdir(parents=True, exist_ok=True)
        if not self.disk_path.exists():
            # 预置「已备份的基盘」：整块大小的可识别图案，内容视为基线的一部分。
            with open(self.disk_path, "wb") as fh:
                fh.seek(self.block_count * BLOCK_SIZE - 1)
                fh.write(b"\x00")
                fh.flush()
                os.fsync(fh.fileno())
            with open(self.disk_path, "r+b") as fh:
                for idx in range(self.block_count):
                    fh.write(self._baseline_block(idx))
                fh.flush()
                os.fsync(fh.fileno())
        if self.state_path.exists():
            self.state = json.loads(self.state_path.read_text())
            self._migrate_state_locked()
        else:
            self.state = {
                "block_size": BLOCK_SIZE,
                "block_count": self.block_count,
                "write_seq": 0,
                "baseline_seq": 0,  # 基盘备份对应的开单时刻
                "baseline_ticket_id": None,
                "baseline": self._initial_balance_record(),
                "rebase_diff": [],  # 最近一次换基盘的差异块，首次确认后清空
                "dirty": {},  # block_no(str) -> 最后写入代次
                "pending_ticket_id": None,
                "tickets": {},
                "switch_jobs": {},
            }
            self._persist_state_locked()
        self._recover_switch_jobs_locked()

    def _initial_balance_record(self) -> dict[str, Any]:
        return {
            "baseline_id": "BASE-INITIAL",
            "image_file": None,
            "sha256": self._initial_disk_digest(),
            "switch_seq": None,
            "switched_at": None,
        }

    def _migrate_state_locked(self) -> None:
        """补齐旧版本状态文件里缺失的换基盘字段。"""
        if "baseline" not in self.state:
            self.state["baseline"] = self._initial_balance_record()
        self.state.setdefault("rebase_diff", [])
        self.state.setdefault("switch_jobs", {})
        # 初始基盘（未发生过切换）不允许挂着差异块集合。
        if self.state["baseline"].get("switch_seq") is None:
            self.state["rebase_diff"] = []
        self._persist_state_locked()

    def _recover_switch_jobs_locked(self) -> None:
        """重启恢复：比对线程已随进程消失，comparing 任务只能判失败重新提交。"""
        for job in self.state["switch_jobs"].values():
            if job["status"] == "comparing":
                job["status"] = "failed"
                job["error"] = "服务重启导致比对中断，镜像未切换，请重新提交切换任务"
        self._persist_state_locked()

    @staticmethod
    def _baseline_block(block_no: int) -> bytes:
        # 4 字节小端块号 + 固定填充，整好 4 KiB。
        head = block_no.to_bytes(4, "little")
        return head + (b"BASELINE-DISK\x00" * ((BLOCK_SIZE - 4) // 14 + 1))[: BLOCK_SIZE - 4]

    def _initial_disk_digest(self) -> str:
        # 与预置基盘逐块一致的确定性摘要（不依赖盘文件当前状态，纯图案推导）。
        h = hashlib.sha256()
        for idx in range(self.block_count):
            h.update(self._baseline_block(idx))
        return h.hexdigest()

    # ------------------------------------------------------------------ 状态持久化
    def _persist_state_locked(self) -> None:
        tmp = self.state_path.with_suffix(".json.tmp")
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(self.state, fh, ensure_ascii=False, indent=2, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.state_path)

    def _ticket_dir(self, ticket_id: str) -> Path:
        return self.tickets_dir / ticket_id

    def _snapshot_block_path(self, ticket_id: str, block_no: int) -> Path:
        return self._ticket_dir(ticket_id) / "blocks" / f"block_{block_no:08d}.bin"

    # ------------------------------------------------------------------ 盘读写
    def read_block(self, block_no: int) -> bytes:
        if not 0 <= block_no < self.block_count:
            raise HTTPException(status_code=404, detail="block_no 超出盘范围")
        with open(self.disk_path, "rb") as fh:
            data = os.pread(fh.fileno(), BLOCK_SIZE, block_no * BLOCK_SIZE)
        if len(data) != BLOCK_SIZE:  # 理论上不会发生，盘初始化时已固定大小
            raise HTTPException(status_code=500, detail="盘文件长度异常，读不到完整块")
        return data

    def write_block(self, block_no: int, data: bytes) -> dict[str, Any]:
        if not 0 <= block_no < self.block_count:
            raise HTTPException(status_code=404, detail="block_no 超出盘范围")
        if len(data) != BLOCK_SIZE:
            raise HTTPException(
                status_code=422,
                detail=f"只支持 {BLOCK_SIZE} 字节整块写入，收到 {len(data)} 字节",
            )
        with self.lock:
            with open(self.disk_path, "r+b") as fh:
                os.pwrite(fh.fileno(), data, block_no * BLOCK_SIZE)
                fh.flush()
                os.fsync(fh.fileno())
            self.state["write_seq"] += 1
            seq = self.state["write_seq"]
            self.state["dirty"][str(block_no)] = seq
            self._persist_state_locked()
            return {
                "block_no": block_no,
                "bytes_written": BLOCK_SIZE,
                "write_seq": seq,
                "pending_ticket_id": self.state["pending_ticket_id"],
            }

    # ------------------------------------------------------------------ 备份单
    def _ticket_block_set_locked(self) -> tuple[list[int], list[int], list[int]]:
        """计算开单块集合，返回 (并集, 换基差异部分, 写代次脏块部分)。"""
        baseline_seq = self.state["baseline_seq"]
        diff_part = [int(no) for no in self.state.get("rebase_diff", [])]
        dirty_part = [
            int(no)
            for no, seq in self.state["dirty"].items()
            if seq > baseline_seq
        ]
        union = sorted(set(diff_part) | set(dirty_part))
        return union, sorted(diff_part), sorted(dirty_part)

    def open_ticket(self) -> dict[str, Any]:
        with self.lock:
            if self.state["pending_ticket_id"] is not None:
                raise HTTPException(
                    status_code=409,
                    detail=(
                        "已有待确认备份单 "
                        f"{self.state['pending_ticket_id']}，每次只能开一张票"
                    ),
                )
            baseline_seq = self.state["baseline_seq"]
            baseline = dict(self.state["baseline"])
            dirty_blocks, diff_part, dirty_part = self._ticket_block_set_locked()

            ticket_id = f"{TICKET_PREFIX}-{datetime.now(timezone.utc):%Y%m%d%H%M%S}-{uuid.uuid4().hex[:8]}"
            ticket_dir = self._ticket_dir(ticket_id)
            (ticket_dir / "blocks").mkdir(parents=True, exist_ok=False)

            opened_seq = self.state["write_seq"]
            blocks_meta: list[dict[str, Any]] = []
            try:
                for block_no in dirty_blocks:
                    # COW 快照：复制开单瞬间的块内容，与活动盘彻底解耦。
                    with open(self.disk_path, "rb") as fh:
                        payload = os.pread(fh.fileno(), BLOCK_SIZE, block_no * BLOCK_SIZE)
                    snap_path = self._snapshot_block_path(ticket_id, block_no)
                    with open(snap_path, "wb") as fh:
                        fh.write(payload)
                        fh.flush()
                        os.fsync(fh.fileno())
                    blocks_meta.append(
                        {
                            "block_no": block_no,
                            "size": BLOCK_SIZE,
                            "offset": block_no * BLOCK_SIZE,
                            "sha256": _sha256_file(snap_path),
                        }
                    )

                manifest = {
                    "manifest_version": 2,
                    "ticket_id": ticket_id,
                    "opened_at": utc_now_iso(),
                    "opened_seq": opened_seq,
                    "baseline_seq": baseline_seq,
                    "baseline": {
                        "baseline_id": baseline["baseline_id"],
                        "image_file": baseline["image_file"],
                        "sha256": baseline["sha256"],
                        "switch_seq": baseline["switch_seq"],
                    },
                    "rebase_diff_blocks": diff_part,
                    "dirty_blocks": dirty_part,
                    "block_size": BLOCK_SIZE,
                    "block_count": self.block_count,
                    "dirty_block_count": len(dirty_blocks),
                    "blocks": blocks_meta,
                }
                manifest_path = ticket_dir / "manifest.json"
                manifest_path.write_text(
                    json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True),
                    encoding="utf-8",
                )

                ticket_view = {
                    "ticket_id": ticket_id,
                    "status": "pending",
                    "opened_at": manifest["opened_at"],
                    "opened_seq": opened_seq,
                    "baseline_seq": baseline_seq,
                    "baseline_id": baseline["baseline_id"],
                    "baseline_sha256": baseline["sha256"],
                    "rebase_diff_blocks": diff_part,
                    "dirty_blocks": dirty_blocks,
                    "manifest_path": str(manifest_path),
                    "package_path": None,
                    "confirmed_at": None,
                    "discarded_at": None,
                }
                self.state["tickets"][ticket_id] = ticket_view
                self.state["pending_ticket_id"] = ticket_id
                self._persist_state_locked()
            except BaseException:
                # 开单失败必须回滚：清掉半成品目录，且不得占用 pending 名额
                shutil.rmtree(ticket_dir, ignore_errors=True)
                self.state["tickets"].pop(ticket_id, None)
                if self.state.get("pending_ticket_id") == ticket_id:
                    self.state["pending_ticket_id"] = None
                raise
            return dict(ticket_view)

    def _get_ticket(self, ticket_id: str) -> dict[str, Any]:
        ticket = self.state["tickets"].get(ticket_id)
        if ticket is None:
            raise HTTPException(status_code=404, detail=f"备份单 {ticket_id} 不存在")
        return ticket

    def package_ticket(self, ticket_id: str) -> dict[str, Any]:
        ticket = self._get_ticket(ticket_id)
        pkg_lock = self._get_package_lock(ticket_id)
        with pkg_lock:
            ticket_dir = self._ticket_dir(ticket_id)
            package_path = ticket_dir / f"{ticket_id}.tar"
            manifest_path = ticket_dir / "manifest.json"
            if package_path.exists():
                # 已打过包：快照不可变，直接复用，保证重复下载拿到同一份增量。
                return {
                    "ticket_id": ticket_id,
                    "package_path": str(package_path),
                    "package_size": package_path.stat().st_size,
                    "package_sha256": _sha256_file(package_path),
                    "reused": True,
                }
            if ticket["status"] != "pending":
                # 放弃后仍允许下载留档的快照（内容不变），但不能新建包。
                raise HTTPException(
                    status_code=409,
                    detail=f"备份单 {ticket_id} 状态为 {ticket['status']}，不可打包",
                )
            # 按块号排序、固定 uid/gid/mtime，保证同一增量每次打包字节一致。
            with tarfile.open(package_path, "w", format=tarfile.USTAR_FORMAT) as tar:
                tar.add(
                    manifest_path,
                    arcname=f"{ticket_id}/manifest.json",
                    filter=_normalize_tarinfo,
                )
                blocks_dir = ticket_dir / "blocks"
                for snap in sorted(blocks_dir.iterdir()):
                    tar.add(
                        snap,
                        arcname=f"{ticket_id}/blocks/{snap.name}",
                        filter=_normalize_tarinfo,
                    )
            return {
                "ticket_id": ticket_id,
                "package_path": str(package_path),
                "package_size": package_path.stat().st_size,
                "package_sha256": _sha256_file(package_path),
                "reused": False,
            }

    def _get_package_lock(self, ticket_id: str) -> threading.Lock:
        with self.lock:
            lock = self._package_locks.get(ticket_id)
            if lock is None:
                lock = threading.Lock()
                self._package_locks[ticket_id] = lock
            return lock

    def confirm_ticket(self, ticket_id: str) -> dict[str, Any]:
        with self.lock:
            ticket = self._get_ticket(ticket_id)
            if ticket["status"] != "pending":
                # 旧单的迟到确认：绝不允许推进基线。
                raise HTTPException(
                    status_code=409,
                    detail=(
                        f"备份单 {ticket_id} 已 {ticket['status']}，"
                        "迟到确认被拒绝，基线保持不变"
                    ),
                )
            if self.state["pending_ticket_id"] != ticket_id:
                # 防御性分支：pending 票必然是当前票。
                raise HTTPException(status_code=409, detail="该备份单不是当前待确认单")
            ticket["status"] = "confirmed"
            ticket["confirmed_at"] = utc_now_iso()
            self.state["pending_ticket_id"] = None
            # 基线推进到「这张票的开单时刻」；开单之后的写入（seq 更大）留给下一轮。
            self.state["baseline_seq"] = ticket["opened_seq"]
            self.state["baseline_ticket_id"] = ticket_id
            # 新基盘下首次确认：换基差异已被这份增量完整带走，回到纯代次语义。
            self.state["rebase_diff"] = []
            self._persist_state_locked()
            return dict(ticket)

    def discard_ticket(self, ticket_id: str) -> dict[str, Any]:
        with self.lock:
            ticket = self._get_ticket(ticket_id)
            if ticket["status"] != "pending":
                raise HTTPException(
                    status_code=409,
                    detail=f"备份单 {ticket_id} 已是 {ticket['status']} 状态，无需放弃",
                )
            if self.state["pending_ticket_id"] != ticket_id:
                raise HTTPException(status_code=409, detail="该备份单不是当前待确认单")
            ticket["status"] = "discarded"
            ticket["discarded_at"] = utc_now_iso()
            self.state["pending_ticket_id"] = None
            # 刻意不动 baseline_seq / rebase_diff / dirty：未确认内容全部留给下一轮。
            self._persist_state_locked()
            return dict(ticket)

    def snapshot_state(self) -> dict[str, Any]:
        with self.lock:
            return json.loads(json.dumps(self.state))  # 深拷贝，避免外部改动

    # ------------------------------------------------------------------ 换基盘
    def _resolve_image_path(self, image_file: str) -> Path:
        """镜像只允许按文件名取自只读目录，拒绝任何路径穿越。"""
        if not image_file or "\x00" in image_file or image_file in (".", ".."):
            raise HTTPException(status_code=400, detail="镜像文件名非法")
        if image_file != Path(image_file).name or "/" in image_file or "\\" in image_file:
            raise HTTPException(
                status_code=400,
                detail="只接受只读镜像目录下的文件名（不含路径分隔符）",
            )
        base = self.images_dir.resolve()
        candidate = (base / image_file).resolve()
        if base not in candidate.parents:
            raise HTTPException(status_code=400, detail="镜像路径越界")
        return candidate

    def _verify_image_locked(self, image_path: Path, expected_sha256: str) -> int:
        """核验镜像：存在、同尺寸、摘要一致。返回镜像字节数。"""
        if not image_path.is_file():
            raise HTTPException(status_code=404, detail=f"镜像 {image_path.name} 不存在")
        size = image_path.stat().st_size
        expected_size = self.block_count * BLOCK_SIZE
        if size != expected_size:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"镜像尺寸 {size} 与活动盘 {expected_size} 不一致"
                    f"（需同尺寸：{self.block_count} 块 × {BLOCK_SIZE} 字节）"
                ),
            )
        actual = _sha256_file(image_path)
        if actual != expected_sha256.lower():
            raise HTTPException(
                status_code=400,
                detail=f"镜像 SHA-256 核验失败：期望 {expected_sha256}，实际 {actual}",
            )
        return size

    def _active_job_locked(self) -> dict[str, Any] | None:
        for job in self.state["switch_jobs"].values():
            if job["status"] in ("comparing", "ready"):
                return job
        return None

    def submit_switch(self, payload: SwitchRequest) -> dict[str, Any]:
        image_file = payload.image_file.strip()
        expected_sha256 = payload.sha256.strip().lower()
        if len(expected_sha256) != 64 or any(c not in "0123456789abcdef" for c in expected_sha256):
            raise HTTPException(status_code=400, detail="sha256 必须是 64 位十六进制字符串")
        image_path = self._resolve_image_path(image_file)

        with self.lock:
            active = self._active_job_locked()
            if active is not None:
                raise HTTPException(
                    status_code=409,
                    detail=(
                        f"已有换基任务 {active['job_id']} 处于 {active['status']}，"
                        "请先 commit/cancel 或等其结束"
                    ),
                )
            # 核验失败直接报错：不建任务、不碰基盘，原基盘原样保留。
            image_size = self._verify_image_locked(image_path, expected_sha256)

            job_id = (
                f"{SWITCH_PREFIX}-{datetime.now(timezone.utc):%Y%m%d%H%M%S}-{uuid.uuid4().hex[:8]}"
            )
            now = utc_now_iso()
            # 切换时刻 = 比对起始时刻：此后写入的块由脏集合兜底，此前的差异由比对兜底。
            compare_start_seq = self.state["write_seq"]
            job = {
                "job_id": job_id,
                "image_file": image_file,
                "image_path": str(image_path),
                "image_sha256": expected_sha256,
                "image_size": image_size,
                "status": "comparing",
                "submitted_at": now,
                "compare_started_at": now,
                "compare_start_seq": compare_start_seq,
                "compare_finished_at": None,
                "compared_blocks": 0,
                "total_blocks": self.block_count,
                "diff_blocks": [],
                "diff_block_count": 0,
                "diff_digest": None,
                "switch_seq": None,
                "committed_at": None,
                "error": None,
            }
            self.state["switch_jobs"][job_id] = job
            self._persist_state_locked()

        # 后台比对：不持全局锁，值班员照常读写活动盘、照常开备份单。
        thread = threading.Thread(
            target=self._run_comparison, args=(job_id,), name=f"rebase-{job_id}", daemon=True
        )
        thread.start()
        return dict(job)

    def _run_comparison(self, job_id: str) -> None:
        try:
            with self.lock:
                job = self.state["switch_jobs"].get(job_id)
                if job is None or job["status"] != "comparing":
                    return
                image_path = Path(job["image_path"])
                if not image_path.is_file():
                    raise FileNotFoundError(f"镜像 {job['image_file']} 已不在只读目录")
                diff_blocks: list[int] = []
                compared = 0

            disk_fd = os.open(self.disk_path, os.O_RDONLY)
            image_fd = os.open(image_path, os.O_RDONLY)
            try:
                for block_no in range(self.block_count):
                    with self.lock:
                        if self.state["switch_jobs"][job_id]["status"] == "canceled":
                            return
                    # 定位读在锁外执行：与写盘请求并发，互不阻塞。
                    disk_block = os.pread(disk_fd, BLOCK_SIZE, block_no * BLOCK_SIZE)
                    image_block = os.pread(image_fd, BLOCK_SIZE, block_no * BLOCK_SIZE)
                    if self.compare_delay:
                        # 仅用于演练时放慢比对，便于观察期间写盘/开单；锁外等待不占状态锁。
                        time.sleep(self.compare_delay)
                    compared += 1
                    is_diff = disk_block != image_block
                    need_persist = compared % PROGRESS_PERSIST_EVERY == 0
                    if is_diff:
                        with self.lock:
                            job = self.state["switch_jobs"][job_id]
                            if job["status"] == "canceled":
                                return
                            job["diff_blocks"].append(block_no)
                            job["diff_block_count"] = len(job["diff_blocks"])
                            job["compared_blocks"] = compared
                            self._persist_state_locked()
                    elif need_persist:
                        with self.lock:
                            job = self.state["switch_jobs"][job_id]
                            if job["status"] == "canceled":
                                return
                            job["compared_blocks"] = compared
                            self._persist_state_locked()
            finally:
                os.close(disk_fd)
                os.close(image_fd)

            with self.lock:
                job = self.state["switch_jobs"][job_id]
                if job["status"] == "canceled":
                    return
                diff_sorted = sorted(job["diff_blocks"])
                job["diff_blocks"] = diff_sorted
                job["diff_block_count"] = len(diff_sorted)
                job["compared_blocks"] = self.block_count
                job["diff_digest"] = _sha256_of_block_list(diff_sorted)
                job["status"] = "ready"
                job["compare_finished_at"] = utc_now_iso()
                self._persist_state_locked()
        except BaseException as exc:  # 比对失败落盘为 failed，基盘不受影响
            with self.lock:
                job = self.state["switch_jobs"].get(job_id)
                if job is None or job["status"] == "canceled":
                    return
                job["status"] = "failed"
                job["error"] = f"比对失败: {exc!r}"
                job["compare_finished_at"] = utc_now_iso()
                self._persist_state_locked()

    def get_switch_job(self, job_id: str) -> dict[str, Any]:
        with self.lock:
            job = self.state["switch_jobs"].get(job_id)
            if job is None:
                raise HTTPException(status_code=404, detail=f"换基任务 {job_id} 不存在")
            return dict(job)

    def list_switch_jobs(self) -> dict[str, Any]:
        with self.lock:
            jobs = [dict(j) for j in self.state["switch_jobs"].values()]
        jobs.sort(key=lambda j: j["submitted_at"])
        active = next((j["job_id"] for j in jobs if j["status"] in ("comparing", "ready")), None)
        return {"active_job_id": active, "jobs": jobs}

    def commit_switch(self, job_id: str) -> dict[str, Any]:
        with self.lock:
            job = self.state["switch_jobs"].get(job_id)
            if job is None:
                raise HTTPException(status_code=404, detail=f"换基任务 {job_id} 不存在")
            # 已报成功的切换永远保留：重复 commit 幂等返回。
            if job["status"] == "committed":
                if self.state["baseline"].get("image_file") == job["image_file"]:
                    return dict(job)
                raise HTTPException(
                    status_code=409,
                    detail="该任务曾提交成功，但当前基盘已被后续切换覆盖，不可重复提交",
                )
            if job["status"] != "ready":
                raise HTTPException(
                    status_code=409,
                    detail=f"换基任务状态为 {job['status']}，只有 ready 任务可提交切换",
                )
            if self.state["pending_ticket_id"] is not None:
                # 有待确认单时挡住切换，原基盘原样保留。
                raise HTTPException(
                    status_code=409,
                    detail=(
                        f"仍有待确认备份单 {self.state['pending_ticket_id']}，"
                        "请先确认或放弃后再提交切换，原基盘保留"
                    ),
                )
            image_path = Path(job["image_path"])
            # 提交前再次核验：只读目录里的镜像被替换/损坏时绝不切换。
            # 目录在容器内只读挂载；此处为纵深防御，复核在锁外做更稳妥，
            # 但状态判定必须在锁内，故先记录待校验值，出锁复核后二次确认。
            image_file = job["image_file"]
            expected_sha256 = job["image_sha256"]
            expected_size = job["image_size"]

        # 锁外复核摘要（长 I/O 不阻塞写盘）；只读目录语义下镜像不会被本服务改动。
        if not image_path.is_file():
            raise HTTPException(status_code=404, detail=f"镜像 {image_file} 已不存在，切换拒绝")
        if image_path.stat().st_size != expected_size or _sha256_file(image_path) != expected_sha256:
            with self.lock:
                job = self.state["switch_jobs"][job_id]
                if job["status"] == "ready":
                    job["status"] = "failed"
                    job["error"] = "提交前复核镜像失败：尺寸或 SHA-256 不再匹配"
                    self._persist_state_locked()
            raise HTTPException(status_code=400, detail="镜像复核失败，原基盘保留")

        with self.lock:
            # 二次确认：锁外复核期间状态可能变化。
            job = self.state["switch_jobs"][job_id]
            if job["status"] == "committed":
                return dict(job)
            if job["status"] != "ready":
                raise HTTPException(status_code=409, detail=f"任务状态已变为 {job['status']}")
            if self.state["pending_ticket_id"] is not None:
                raise HTTPException(
                    status_code=409,
                    detail=(
                        f"仍有待确认备份单 {self.state['pending_ticket_id']}，"
                        "原基盘保留"
                    ),
                )
            switch_seq = job["compare_start_seq"]
            new_baseline = {
                "baseline_id": job_id,
                "image_file": job["image_file"],
                "sha256": job["image_sha256"],
                "switch_seq": switch_seq,
                "switched_at": utc_now_iso(),
            }
            # 关键原子点：基盘标识与差异块集合在同一次状态写入里落地，
            # 崩溃重启后二者必然对应同一次切换结果。
            self.state["baseline"] = new_baseline
            self.state["baseline_seq"] = switch_seq
            self.state["baseline_ticket_id"] = None
            self.state["rebase_diff"] = list(job["diff_blocks"])
            job["status"] = "committed"
            job["committed_at"] = utc_now_iso()
            job["switch_seq"] = switch_seq
            self._persist_state_locked()
            return dict(job)

    def cancel_switch(self, job_id: str) -> dict[str, Any]:
        with self.lock:
            job = self.state["switch_jobs"].get(job_id)
            if job is None:
                raise HTTPException(status_code=404, detail=f"换基任务 {job_id} 不存在")
            if job["status"] in ("committed", "failed", "canceled"):
                raise HTTPException(
                    status_code=409,
                    detail=f"换基任务已处于终态 {job['status']}，不可取消",
                )
            job["status"] = "canceled"
            job["error"] = "人工取消"
            job["compare_finished_at"] = utc_now_iso()
            self._persist_state_locked()
            return dict(job)

    def list_images(self) -> dict[str, Any]:
        if not self.images_dir.is_dir():
            return {"images_dir": str(self.images_dir), "images": []}
        items = []
        for p in sorted(self.images_dir.iterdir()):
            if p.is_file():
                items.append({"name": p.name, "size": p.stat().st_size})
        return {"images_dir": str(self.images_dir), "images": items}


def _normalize_tarinfo(info: tarfile.TarInfo) -> tarfile.TarInfo:
    info.uid = info.gid = 0
    info.uname = info.gname = ""
    info.mtime = 0
    info.mode = 0o644
    return info


# ---------------------------------------------------------------------- FastAPI
data_dir = Path(os.environ.get("DATA_DIR", "/data")).resolve()
images_dir = Path(os.environ.get("IMAGES_DIR", "/images")).resolve()
block_count = int(os.environ.get("BLOCK_COUNT", str(DEFAULT_BLOCK_COUNT)))
store = BackupStore(data_dir, images_dir, block_count)


@asynccontextmanager
async def lifespan(_: FastAPI):
    store.init_storage()
    yield


app = FastAPI(title="单盘 4KiB 增量备份 API（支持换基盘）", version="2.0.0", lifespan=lifespan)


@app.get("/health")
def health() -> dict[str, Any]:
    return {"status": "ok", "block_size": BLOCK_SIZE, "block_count": store.block_count}


@app.get("/disk/info")
def disk_info() -> dict[str, Any]:
    st = store.snapshot_state()
    active = None
    for job in st["switch_jobs"].values():
        if job["status"] in ("comparing", "ready"):
            active = job
            break
    return {
        "disk_path": str(store.disk_path),
        "block_size": BLOCK_SIZE,
        "block_count": store.block_count,
        "disk_bytes": store.block_count * BLOCK_SIZE,
        "write_seq": st["write_seq"],
        "baseline_seq": st["baseline_seq"],
        "baseline_ticket_id": st["baseline_ticket_id"],
        "baseline_id": st["baseline"]["baseline_id"],
        "baseline_sha256": st["baseline"]["sha256"],
        "baseline_image_file": st["baseline"]["image_file"],
        "rebase_diff_block_count": len(st.get("rebase_diff", [])),
        "active_switch_job_id": active["job_id"] if active else None,
        "active_switch_job_status": active["status"] if active else None,
        "pending_ticket_id": st["pending_ticket_id"],
        "dirty_block_count": sum(
            1 for no, seq in st["dirty"].items() if seq > st["baseline_seq"]
        ),
    }


@app.get("/disk/blocks/{block_no}")
def read_disk_block(block_no: int) -> Response:
    return Response(content=store.read_block(block_no), media_type="application/octet-stream")


@app.put("/disk/blocks/{block_no}")
async def write_disk_block(block_no: int, request: Request) -> dict[str, Any]:
    # 显式读取原始请求体，避免 FastAPI 把 bytes 形参误判为查询参数或做 JSON 解析
    payload = await request.body()
    return store.write_block(block_no, payload)


@app.post("/backup/tickets", status_code=201)
def open_backup_ticket() -> dict[str, Any]:
    return store.open_ticket()


@app.get("/backup/tickets")
def list_tickets() -> dict[str, Any]:
    st = store.snapshot_state()
    return {
        "pending_ticket_id": st["pending_ticket_id"],
        "tickets": list(st["tickets"].values()),
    }


@app.get("/backup/tickets/{ticket_id}")
def get_ticket(ticket_id: str) -> dict[str, Any]:
    return store._get_ticket(ticket_id)


@app.post("/backup/tickets/{ticket_id}/package")
def package_backup(ticket_id: str) -> dict[str, Any]:
    return store.package_ticket(ticket_id)


@app.get("/backup/tickets/{ticket_id}/download")
def download_backup(ticket_id: str):
    ticket = store._get_ticket(ticket_id)
    result = store.package_ticket(ticket_id)  # 未打包则现打；已打包则复用
    package_path = Path(result["package_path"])
    headers = {
        "X-Ticket-Id": ticket_id,
        "X-Ticket-Status": ticket["status"],
        "X-Package-Sha256": result["package_sha256"],
    }
    if ticket.get("baseline_sha256"):
        headers["X-Baseline-Sha256"] = ticket["baseline_sha256"]
    return FileResponse(
        package_path,
        media_type="application/x-tar",
        filename=package_path.name,
        headers=headers,
    )


@app.post("/backup/tickets/{ticket_id}/confirm")
def confirm_backup(ticket_id: str) -> dict[str, Any]:
    return store.confirm_ticket(ticket_id)


@app.post("/backup/tickets/{ticket_id}/discard")
def discard_backup(ticket_id: str) -> dict[str, Any]:
    return store.discard_ticket(ticket_id)


# ------------------------------------------------------------------ 换基盘 API
@app.get("/baseline")
def get_baseline() -> dict[str, Any]:
    st = store.snapshot_state()
    return {
        "baseline": st["baseline"],
        "baseline_seq": st["baseline_seq"],
        "rebase_diff_blocks": st.get("rebase_diff", []),
        "rebase_diff_block_count": len(st.get("rebase_diff", [])),
    }


@app.get("/baseline/images")
def get_images() -> dict[str, Any]:
    return store.list_images()


@app.post("/baseline/switch", status_code=202)
def submit_baseline_switch(payload: SwitchRequest) -> dict[str, Any]:
    return store.submit_switch(payload)


@app.get("/baseline/switch/jobs")
def list_baseline_switch_jobs() -> dict[str, Any]:
    return store.list_switch_jobs()


@app.get("/baseline/switch/jobs/{job_id}")
def get_baseline_switch_job(job_id: str) -> dict[str, Any]:
    return store.get_switch_job(job_id)


@app.post("/baseline/switch/jobs/{job_id}/commit")
def commit_baseline_switch(job_id: str) -> dict[str, Any]:
    return store.commit_switch(job_id)


@app.post("/baseline/switch/jobs/{job_id}/cancel")
def cancel_baseline_switch(job_id: str) -> dict[str, Any]:
    return store.cancel_switch(job_id)


@app.get("/state")
def get_state() -> dict[str, Any]:
    return store.snapshot_state()
