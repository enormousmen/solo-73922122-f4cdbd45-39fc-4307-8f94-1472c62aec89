"""单盘增量备份 API。

设计要点
========
* 盘是本地文件 ``data/disk.img``，按 4 KiB 整块编号（0 起），只接受整块读写。
* 维护一份持久化状态 ``data/state.json``：
    - ``baseline_seq``：上一份「已确认」备份的开单时刻（单调递增的写代次）。
    - 每次成功写块都会推进 ``write_seq``；脏块记录最后被写的代次 ``dirty[block_no]``。
* 开单（ticket）时对每个脏块做 copy-on-write 快照：把开单瞬间的块内容复制到
  ``data/tickets/<id>/blocks/``，之后盘怎么改写都不影响这份增量。
* 同一时刻至多存在一张 pending 票；同一块在待确认期间无论被改写多少次，
  快照目录里始终只有它的一份块数据（块号即文件名，重复写不会新增文件）。
* 确认：只有当前 pending 票可确认，基线推进到该票的开单代次。
* 放弃：基线不动，期间的写入仍留在脏集合里，留给下一轮；
  对已放弃/已确认的旧单再做确认会被拒绝（迟到确认不得推进基线）。
* 所有改状态的路径都在同一把 RLock 内完成；FastAPI 的同步端点在线程池运行，
  因此打包/下载/开单期间其他写请求仍然可以继续被处理（写盘不被长操作阻塞）。
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import tarfile
import threading
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse

BLOCK_SIZE = 4096
DEFAULT_BLOCK_COUNT = 256  # 默认 1 MiB 小盘，可用环境变量 BLOCK_COUNT 覆盖
TICKET_PREFIX = "BK"


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class BackupStore:
    """封装盘文件、状态文件与备份单快照的全部持久化操作。"""

    def __init__(self, data_dir: Path, block_count: int) -> None:
        self.data_dir = data_dir
        self.tickets_dir = data_dir / "tickets"
        self.disk_path = data_dir / "disk.img"
        self.state_path = data_dir / "state.json"
        self.block_count = block_count
        # 保护全部内存状态与状态文件写入；盘文件的定位读/写本身原子，无需跨锁持有。
        self.lock = threading.RLock()
        # 每张票打包时单独上锁，避免并发打包重复劳动，也不阻塞写盘。
        self._package_locks: dict[str, threading.Lock] = {}
        self.state: dict[str, Any] = {}

    # ------------------------------------------------------------------ 初始化
    def init_storage(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.tickets_dir.mkdir(parents=True, exist_ok=True)
        if not self.disk_path.exists():
            # 预置「已备份的基盘」：整块大小的可识别图案，内容视为基线的一部分。
            with open(self.disk_path, "wb") as fh:
                fh.seek(self.block_count * BLOCK_SIZE - 1)
                fh.write(b"\x00")
                fh.flush()
                os.fsync(fh.fileno())
            # 顺手把基盘图案填上，便于肉眼/校验辨认。
            with open(self.disk_path, "r+b") as fh:
                for idx in range(self.block_count):
                    fh.write(self._baseline_block(idx))
                fh.flush()
                os.fsync(fh.fileno())
        if self.state_path.exists():
            self.state = json.loads(self.state_path.read_text())
        else:
            self.state = {
                "block_size": BLOCK_SIZE,
                "block_count": self.block_count,
                "write_seq": 0,
                "baseline_seq": 0,  # 基盘备份对应的开单时刻
                "baseline_ticket_id": None,
                "dirty": {},  # block_no(str) -> 最后写入代次
                "pending_ticket_id": None,
                "tickets": {},
            }
            self._persist_state_locked()

    @staticmethod
    def _baseline_block(block_no: int) -> bytes:
        # 4 字节小端块号 + 固定填充，整好 4 KiB。
        head = block_no.to_bytes(4, "little")
        return head + (b"BASELINE-DISK\x00" * ((BLOCK_SIZE - 4) // 14 + 1))[: BLOCK_SIZE - 4]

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
            # 起点：上一份已确认备份的开单时刻；只取该时刻之后写过的块。
            dirty_blocks = [
                int(no)
                for no, seq in self.state["dirty"].items()
                if seq > baseline_seq
            ]
            dirty_blocks.sort()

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
                    "ticket_id": ticket_id,
                    "opened_at": utc_now_iso(),
                    "opened_seq": opened_seq,
                    "baseline_seq": baseline_seq,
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
            # 刻意不动 baseline_seq 与 dirty：未确认期间的写入仍纳入下一轮。
            self._persist_state_locked()
            return dict(ticket)

    def snapshot_state(self) -> dict[str, Any]:
        with self.lock:
            return json.loads(json.dumps(self.state))  # 深拷贝，避免外部改动


def _normalize_tarinfo(info: tarfile.TarInfo) -> tarfile.TarInfo:
    info.uid = info.gid = 0
    info.uname = info.gname = ""
    info.mtime = 0
    info.mode = 0o644
    return info


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


# ---------------------------------------------------------------------- FastAPI
data_dir = Path(os.environ.get("DATA_DIR", "/data")).resolve()
block_count = int(os.environ.get("BLOCK_COUNT", str(DEFAULT_BLOCK_COUNT)))
store = BackupStore(data_dir, block_count)


@asynccontextmanager
async def lifespan(_: FastAPI):
    store.init_storage()
    yield


app = FastAPI(title="单盘 4KiB 增量备份 API", version="1.0.0", lifespan=lifespan)


@app.get("/health")
def health() -> dict[str, Any]:
    return {"status": "ok", "block_size": BLOCK_SIZE, "block_count": store.block_count}


@app.get("/disk/info")
def disk_info() -> dict[str, Any]:
    st = store.snapshot_state()
    return {
        "disk_path": str(store.disk_path),
        "block_size": BLOCK_SIZE,
        "block_count": store.block_count,
        "disk_bytes": store.block_count * BLOCK_SIZE,
        "write_seq": st["write_seq"],
        "baseline_seq": st["baseline_seq"],
        "baseline_ticket_id": st["baseline_ticket_id"],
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
    return FileResponse(
        package_path,
        media_type="application/x-tar",
        filename=package_path.name,
        headers={
            "X-Ticket-Id": ticket_id,
            "X-Ticket-Status": ticket["status"],
            "X-Package-Sha256": result["package_sha256"],
        },
    )


@app.post("/backup/tickets/{ticket_id}/confirm")
def confirm_backup(ticket_id: str) -> dict[str, Any]:
    return store.confirm_ticket(ticket_id)


@app.post("/backup/tickets/{ticket_id}/discard")
def discard_backup(ticket_id: str) -> dict[str, Any]:
    return store.discard_ticket(ticket_id)


@app.get("/state")
def get_state() -> dict[str, Any]:
    return store.snapshot_state()
