"""并发写盘压力场景。

语义拆分：
A. 开单即 COW 快照，增量内容冻结在开单时刻；开单后的写入只影响活动盘与下一轮。
B. 打包/下载是长操作，期间写盘必须持续成功（写不被打包阻塞）。
C. 同一块被多线程反复改写，票内每块最多一份块数据；状态计数与序列号在线程并发下保持一致。
"""
import concurrent.futures as cf
import hashlib
import io
import os
import sys
import tarfile
import time

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8005"
BS = 4096


def payload(tag: bytes, seq: int) -> bytes:
    # 固定 4 KiB：8 字节标识头 + 小端序列号填充
    head = tag + seq.to_bytes(4, "little")
    return head + seq.to_bytes(BS - len(head), "little")


def main() -> int:
    failures = []
    with httpx.Client(base_url=BASE, timeout=60) as c:
        # 自清理：放弃残留 pending 票，再开一张票吸收全部历史脏块并确认，回到零脏块起点
        tickets = c.get("/backup/tickets").json()
        if tickets["pending_ticket_id"]:
            c.post(f"/backup/tickets/{tickets['pending_ticket_id']}/discard")
        if c.get("/disk/info").json()["dirty_block_count"]:
            t = c.post("/backup/tickets").json()
            assert c.post(f"/backup/tickets/{t['ticket_id']}/confirm").status_code == 200
        assert c.get("/disk/info").json()["dirty_block_count"] == 0

        targets = [50, 51, 52, 53]
        hot = 60

        # ---- 阶段 1：开单前并发猛写（含 hot 块 4 个线程同时反复改写）----
        def writer(block_no: int, rounds: int) -> int:
            ok = 0
            for i in range(rounds):
                r = c.put(f"/disk/blocks/{block_no}", content=payload(b"W", block_no * 10000 + i))
                if r.status_code == 200:
                    ok += 1
                else:
                    failures.append(f"write {block_no} -> {r.status_code} {r.text[:120]}")
            return ok

        with cf.ThreadPoolExecutor(max_workers=8) as ex:
            futs = [ex.submit(writer, b, 30) for b in targets]
            futs += [ex.submit(writer, hot, 30) for _ in range(4)]
            written = sum(f.result() for f in futs)
        print(f"[1] 开单前并发写成功: {written}/{4*30 + 4*30}")

        # 记录开单瞬间活动盘内容（用于和快照逐一比对）
        live_at_open = {b: c.get(f"/disk/blocks/{b}").content for b in targets + [hot]}

        # ---- 阶段 2：开单（此刻生成全部快照）----
        ticket = c.post("/backup/tickets").json()
        tid = ticket["ticket_id"]
        opened_seq = ticket["opened_seq"]
        expect = sorted(targets + [hot])
        if sorted(ticket["dirty_blocks"]) != expect:
            failures.append(f"ticket dirty {ticket['dirty_blocks']} != {expect}")
        print(f"[2] 开单 {tid}，脏块 {sorted(ticket['dirty_blocks'])}，opened_seq={opened_seq}")

        # ---- 阶段 3：打包/下载在后台跑，前台继续猛写（写不得被阻塞）----
        def packer():
            time.sleep(0.1)
            r1 = c.post(f"/backup/tickets/{tid}/package")
            r2 = c.get(f"/backup/tickets/{tid}/download")
            return r1.status_code, r1.json().get("package_sha256"), r2.status_code, r2.content

        with cf.ThreadPoolExecutor(max_workers=9) as ex:
            pf = ex.submit(packer)
            wf = [ex.submit(writer, b, 20) for b in targets]
            wf += [ex.submit(writer, hot, 20) for _ in range(4)]
            during = sum(f.result() for f in wf)
            pkg_status, pkg_hash, dl_status, pkg_bytes = pf.result()
        print(f"[3] 打包/下载期间并发写成功: {during}/{4*20 + 4*20}，打包 HTTP {pkg_status}，下载 HTTP {dl_status}")
        if pkg_status != 200 or dl_status != 200 or during != 4 * 20 + 4 * 20:
            failures.append("packaging blocked writes or failed")

        # ---- 阶段 4：包内每块恰好一份，且内容 == 开单瞬间活动盘（COW 冻结）----
        with tarfile.open(fileobj=io.BytesIO(pkg_bytes)) as tar:
            members = [m for m in tar.getmembers() if "/blocks/" in m.name]
            snap = {
                int(m.name.split("block_")[1].split(".")[0]): tar.extractfile(m).read()
                for m in members
            }
        print(f"[4] 包内块文件数: {len(snap)}（期望 {len(expect)}，hot 块反复写仅一份）")
        if sorted(snap) != expect or len(members) != len(expect):
            failures.append(f"snapshot set {sorted(snap)} != {expect}")
        for b, content in snap.items():
            if content != live_at_open[b]:
                failures.append(f"block {b} snapshot != live content at open time")
        print("[4] 快照内容与开单瞬间活动盘逐块一致:",
              all(snap[b] == live_at_open[b] for b in snap))

        # 重复下载字节完全一致（可重取同一份增量）
        again = c.get(f"/backup/tickets/{tid}/download").content
        h1, h2 = hashlib.sha256(pkg_bytes).hexdigest(), hashlib.sha256(again).hexdigest()
        if h1 != h2 or h1 != pkg_hash:
            failures.append("package bytes not deterministic across downloads")
        print(f"[5] 重复下载哈希一致: {h1 == h2 == pkg_hash}")

        # 快照与开单后的活动盘解耦
        live_now = c.get(f"/disk/blocks/{hot}").content
        if live_now == snap[hot]:
            failures.append("snapshot not isolated from post-open writes")
        print(f"[6] hot 块快照与开单后活动盘解耦: {live_now != snap[hot]}")

        # ---- 阶段 5：确认推进基线；开单后的写入全部留给下一轮 ----
        conf = c.post(f"/backup/tickets/{tid}/confirm").json()
        if conf["status"] != "confirmed":
            failures.append("confirm failed")
        info = c.get("/disk/info").json()
        if info["baseline_seq"] != opened_seq:
            failures.append(f"baseline {info['baseline_seq']} != opened_seq {opened_seq}")
        # 开单后被写过的块应作为下一轮脏块
        nxt = c.post("/backup/tickets").json()
        if sorted(nxt["dirty_blocks"]) != expect:
            failures.append(f"next-round dirty {nxt['dirty_blocks']} != {expect}")
        print(f"[7] 确认后基线={info['baseline_seq']}，下一轮脏块={sorted(nxt['dirty_blocks'])}")
        c.post(f"/backup/tickets/{nxt['ticket_id']}/discard")

        # write_seq 单调且无重复（并发下序列号正确性）
        seqs = [t.get("opened_seq") for t in c.get("/backup/tickets").json()["tickets"]]
        if seqs != sorted(seqs):
            failures.append(f"ticket seq not monotonic: {seqs}")

    if failures:
        print("\nFAILURES:")
        for f in failures:
            print(" -", f)
        return 1
    print("\nALL CONCURRENCY CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
