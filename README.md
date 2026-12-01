# 单盘 4 KiB 增量备份 API

FastAPI + 本地文件实现的单盘备份服务。盘是一个本地文件，按 **4 KiB 整块**编号读写；
值班员在盘不停写的情况下，可以开出一张增量备份单，随时打包、重取、确认或放弃。

## 1. 语义与规则

| 规则 | 实现方式 |
| --- | --- |
| 预置已备份的基盘 | 首次启动生成 `data/disk.img`（默认 256 块 × 4 KiB = 1 MiB），初始基线代次为 0 |
| 4 KiB 整块读写 | 非 4096 字节的写请求返回 422；越界块号返回 404 |
| 同时只有一张待确认单 | 已有 pending 票时再开单返回 409 |
| 增量起点 = 上一份已确认备份的开单时刻 | 每次写块推进单调 `write_seq`，票记录 `opened_seq`，脏块取 `dirty[block] > baseline_seq` |
| 开单时给出写过的块号和当时块内容 | 开单即做 COW 快照，块内容复制到 `data/tickets/<id>/blocks/`，与活动盘解耦 |
| 开单/打包/下载期间可继续写盘 | 同步端点跑在线程池；状态锁只覆盖短临界区，打包读快照不持有全局锁 |
| 确认/放弃前按原编号重取得到同一份增量 | 快照不可变；tar 按块号排序、固定元数据，重复下载字节一致（sha256 相同） |
| 同块反复改写最多额外留一份块数据 | 快照以块号为文件名，票内每块恰好一个文件；脏集合按块号去重 |
| 确认后开单之后的写入留给下一轮 | 确认只把基线推进到 `opened_seq`，更大代次的写入仍留在脏集合 |
| 放弃时未确认写入纳入下一轮 | 放弃不动 `baseline_seq` 与 `dirty`，新票仍能取到这些块 |
| 旧单迟到确认不得推进基线 | 仅当前 pending 票可确认；confirmed/discarded 票再确认返回 409，基线不变 |

状态全部持久化在 `data/state.json`（原子替换 + fsync），进程重启后票据、基线、
快照与可下载的增量包都还在。

## 2. 目录结构

```
app/main.py              # FastAPI 应用与全部备份逻辑
requirements.txt
Dockerfile
docker-compose.yml
scripts/demo_two_rounds.sh   # 两轮备份端到端演示（44 项断言）
scripts/concurrency_check.py # 并发写盘压力场景
scripts/reset_data.sh        # 清空数据目录
data/                        # 运行后生成：disk.img / state.json / tickets/
```

## 3. 用 Docker Compose 启动

```bash
docker compose up --build -d
docker compose ps
curl -s http://127.0.0.1:8000/health
# 日志与停止
docker compose logs -f
docker compose down
```

- 盘大小由环境变量 `BLOCK_COUNT` 控制（默认 256 块 = 1 MiB）。
- `./data` 挂载进容器 `/data`，容器重建数据不丢；要回到全新基盘跑 `scripts/reset_data.sh`。

不用 Docker 时的本地运行方式：

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
DATA_DIR=./data BLOCK_COUNT=256 uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 4. API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 健康检查 |
| GET | `/disk/info` | 盘大小、写代次、基线、当前 pending 票、脏块数 |
| GET | `/disk/blocks/{block_no}` | 读一个 4 KiB 块（原始字节） |
| PUT | `/disk/blocks/{block_no}` | 写一个 4 KiB 块（请求体必须恰好 4096 字节） |
| POST | `/backup/tickets` | 开 open 一张增量备份单（已有待确认单则 409） |
| GET | `/backup/tickets` | 票据流水 |
| GET | `/backup/tickets/{id}` | 单张票据详情（块号、代次、状态） |
| POST | `/backup/tickets/{id}/package` | 打包 tar（已打包则复用，返回 sha256） |
| GET | `/backup/tickets/{id}/download` | 下载增量 tar（未打包会自动打包） |
| POST | `/backup/tickets/{id}/confirm` | 确认（仅 pending 且为当前票） |
| POST | `/backup/tickets/{id}/discard` | 放弃（基线不动） |
| GET | `/state` | 完整持久化状态（排障用） |

tar 包内布局：

```
BK-....tar
└── BK-..../
    ├── manifest.json                # 票号、开单代次、基线代次、每块 sha256/偏移
    └── blocks/
        ├── block_00000005.bin       # 每块一个 4 KiB 文件，块号即文件名
        └── block_00000011.bin
```

## 5. 能跑通两轮备份的 API 请求

下面是等价于 `scripts/demo_two_rounds.sh` 的手工请求流程（假设盘有块 0..255）：

```bash
B=http://127.0.0.1:8000

# 第一轮：写两个块（块 11 写两次，验证同块只留一份快照）
head -c 4096 /dev/urandom > b5.bin
head -c 4096 /dev/urandom > b11a.bin
head -c 4096 /dev/urandom > b11b.bin
curl -sS -X PUT --data-binary @b5.bin   $B/disk/blocks/5
curl -sS -X PUT --data-binary @b11a.bin $B/disk/blocks/11
curl -sS -X PUT --data-binary @b11b.bin $B/disk/blocks/11

# 开第一张票：返回 dirty_blocks=[5,11] 与 opened_seq
T1=$(curl -sS -X POST $B/backup/tickets | jq -r .ticket_id)

# 开单后继续写盘（不影响 T1 的快照）
head -c 4096 /dev/urandom > b11c.bin
curl -sS -X PUT --data-binary @b11c.bin $B/disk/blocks/11
curl -sS -X PUT --data-binary @b5.bin   $B/disk/blocks/20

# 打包、两次下载比对（字节一致），确认
curl -sS -X POST $B/backup/tickets/$T1/package
curl -sS $B/backup/tickets/$T1/download -o t1.a.tar
curl -sS $B/backup/tickets/$T1/download -o t1.b.tar
sha256sum t1.a.tar t1.b.tar
curl -sS -X POST $B/backup/tickets/$T1/confirm

# 第二轮：再写块 5，开 T2，增量只含基线之后的块 [5,11,20]
head -c 4096 /dev/urandom > b5b.bin
curl -sS -X PUT --data-binary @b5b.bin $B/disk/blocks/5
T2=$(curl -sS -X POST $B/backup/tickets | jq -r .ticket_id)
curl -sS -X POST $B/backup/tickets/$T2/package
curl -sS $B/backup/tickets/$T2/download -o t2.tar
tar -tf t2.tar
curl -sS -X POST $B/backup/tickets/$T2/confirm

# 放弃路径
T3=$(curl -sS -X POST $B/backup/tickets | jq -r .ticket_id)
curl -sS -X POST $B/backup/tickets/$T3/discard
curl -sS -X POST $B/backup/tickets/$T3/confirm   # 409，迟到确认不推进基线
```

一键自检（两轮 + 放弃路径 + 边界条件，共 44 项断言）：

```bash
./scripts/demo_two_rounds.sh http://127.0.0.1:8000
```

并发写盘压力自检（8 线程 × 多轮写、打包期间持续写、COW 冻结校验）：

```bash
python scripts/concurrency_check.py http://127.0.0.1:8000
```

## 6. 关键设计说明

- **代次而非时钟**：每次成功写块把 `write_seq` 加一，脏块记录最后写入代次。
  票的 `opened_seq` 就是「开单时刻」，确认时基线推进到该值，不依赖系统时钟，重启后语义不变。
- **COW 快照**：开单时把每个脏块的当时内容复制到票目录；之后活动盘任意改写都不会动快照，
  因此同一块在待确认期间改写再多次，票内始终只有一份块数据。
- **并发模型**：单进程 + 线程池。所有状态变更在一把 `RLock` 的短临界区内完成并原子落盘；
  盘 I/O 用定位读/写（`os.pread/pwrite`），打包只读取快照文件且用每张票独立的锁，
  长操作不阻塞写盘。
- **可重取**：tar 成员按块号排序、固定 uid/gid/mtime/mode，同一票重复打包/下载字节恒定，
  响应头 `X-Package-Sha256` 给出校验和。
