# 单盘 4 KiB 增量备份 API（支持换基盘 / rebase）

FastAPI + 本地文件实现的单盘备份服务。盘是一个本地文件，按 **4 KiB 整块**编号读写；
值班员在盘不停写的情况下，可以开出一张增量备份单，随时打包、重取、确认或放弃。
v2 新增**换基盘**：接收端线下收到一份完整裸盘镜像后，凭「只读目录里的同尺寸镜像文件名
+ SHA-256」提交切换，全盘比对在后台进行，期间照常读写盘、照常开备份单。

## 1. 语义与规则

### 1.1 增量备份（原有能力）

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

### 1.2 换基盘（v2 新增）

接收端线下拿到发送端的完整裸盘镜像，放进服务端**只读目录** `images/`（容器内 `/images`，
以 `:ro` 挂载），值班员只提交**文件名 + SHA-256**。

| 规则 | 实现方式 |
| --- | --- |
| 只接受只读目录下的同尺寸镜像 | 文件名不得含路径分隔符（穿越/绝对路径返回 400）；尺寸不符 400；SHA-256 不符 400，均不建任务、原基盘不动 |
| 全盘比对期间照常读写盘、照常开单 | 提交后返回 202，后台守护线程逐块比对，定位读在状态锁外执行；进度 `compared_blocks` 周期性落盘 |
| 切换不复制活动盘 | commit 只做一次 `state.json` 原子替换，盘文件 inode/大小/内容都不变 |
| 有待确认单时禁止切换 | commit 遇 pending 票返回 409，任务保持 ready、原基盘保留，清票后可再提交 |
| 已报成功的切换必须保留 | committed 任务重复 commit 幂等返回；重启后基盘标识、差异块、任务结果同一次落盘天然对应 |
| 比对中断重启 | 进程消失后 comparing 任务在重启时标记 failed（附原因），镜像未切换，可重新提交 |
| 新基盘首张票的块集合恰好正确 | `rebase_diff（切换时与基盘不同的块）∪ {seq > compare_start_seq 的脏块（切换后写过的块）}`，COW 快照取**开单时**块内容 |
| 增量包写明基盘摘要 | 票 manifest v2 含 `baseline.baseline_id / image_file / sha256 / switch_seq`，下载响应头带 `X-Baseline-Sha256` |
| 旧包按原号原样下载 | 已生成的 tar 永不重写；旧票 manifest 保持切换前的基盘标识，重复下载字节恒定 |
| 首次确认后回到原语义 | 确认把 `rebase_diff` 清空，之后增量只由写代次驱动 |

**为什么块集合是「恰好」的。** 切换时刻定义为比对起始代次 `compare_start_seq`（提交时捕获的
`write_seq`）。任一块 B：

- B 在切换时已与基盘不同 → 要么它在比对读取前/中就不同而进入 `rebase_diff`；
  要么它在被比对读过之后才被写，此时写代次 > `compare_start_seq`，进入脏集合；
- B 在切换时与基盘相同、切换后才被写 → 写代次 > `compare_start_seq`，进入脏集合；
- 两条通道都没命中的块，切换时与基盘相同且之后未写，本就不需要出现在增量里。

两个集合取并集去重，因此首张票恰好覆盖「切换时不同的块 + 切换后写过的块」。

## 2. 目录结构

```
app/main.py                       # FastAPI 应用与全部备份/换基盘逻辑
requirements.txt
Dockerfile
docker-compose.yml                # 额外只读挂载 ./images -> /images
scripts/demo_two_rounds.sh        # 两轮备份端到端演示（44 项断言）
scripts/concurrency_check.py      # 并发写盘压力场景
scripts/demo_rebase.sh            # 换基盘端到端演示（60 项断言，含重放还原）
scripts/make_base_image.py        # 造同尺寸裸盘镜像（拉活动盘快照/图案生成/单块破坏）
scripts/replay_restore.py         # 基盘 + 增量 tar 本地重放还原（纯标准库，python3 -I）
scripts/restart_recovery_check.py # 硬退出/重启恢复三进程演练
scripts/reset_data.sh             # 清空数据目录
data/                             # 运行后生成：disk.img / state.json / tickets/
images/                           # 线下裸盘镜像只读目录（compose 以 :ro 挂载）
```

## 3. 用 Docker Compose 启动

```bash
# 把线下收到的裸盘镜像放进只读目录（文件名即提交凭据之一）
mkdir -p images && cp /path/to/newbase.img images/newbase.img
sha256sum images/newbase.img

docker compose up --build -d
docker compose ps
curl -s http://127.0.0.1:8000/health
curl -s http://127.0.0.1:8000/baseline/images   # 查看只读目录里有哪些镜像
# 日志与停止
docker compose logs -f
docker compose down
```

- 盘大小由环境变量 `BLOCK_COUNT` 控制（默认 256 块 = 1 MiB）。
- `./data` 挂载到 `/data`（读写），`./images` 挂载到 `/images`（**只读**），容器重建数据不丢。
- 演练时可设 `COMPARE_DELAY_SECONDS`（默认 0）给每块比对加间隔，便于观察边比对边写盘。
- 要回到全新基盘跑 `scripts/reset_data.sh`（需先停服务，避免进程持旧内存状态）。

不用 Docker 时的本地运行方式：

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
DATA_DIR=./data IMAGES_DIR=./images BLOCK_COUNT=256 \
  uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 4. API 一览

### 备份单

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 健康检查 |
| GET | `/disk/info` | 盘大小、写代次、当前基盘、活动换基任务、pending 票、脏块数 |
| GET | `/disk/blocks/{block_no}` | 读一个 4 KiB 块（原始字节） |
| PUT | `/disk/blocks/{block_no}` | 写一个 4 KiB 块（请求体必须恰好 4096 字节） |
| POST | `/backup/tickets` | 开一张增量备份单（已有待确认单则 409） |
| GET | `/backup/tickets` | 票据流水 |
| GET | `/backup/tickets/{id}` | 单张票据详情（块号、代次、状态、基盘摘要） |
| POST | `/backup/tickets/{id}/package` | 打包 tar（已打包则复用，返回 sha256） |
| GET | `/backup/tickets/{id}/download` | 下载增量 tar（未打包会自动打包；响应头带基盘摘要） |
| POST | `/backup/tickets/{id}/confirm` | 确认（仅 pending 且为当前票；换基后首次确认清空差异集合） |
| POST | `/backup/tickets/{id}/discard` | 放弃（基线不动，差异集合也不动） |

### 换基盘

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/baseline` | 当前基盘标识（id/文件名/sha256/切换代次）与待备差异块 |
| GET | `/baseline/images` | 只读镜像目录清单（文件名、尺寸） |
| POST | `/baseline/switch` | 提交 `{image_file, sha256}`，核验通过返回 202 并后台比对 |
| GET | `/baseline/switch/jobs` | 全部换基任务与当前活动任务 |
| GET | `/baseline/switch/jobs/{id}` | 单任务状态/进度/差异块/错误原因 |
| POST | `/baseline/switch/jobs/{id}/commit` | 提交切换（ready 且无 pending 票才成功；committed 幂等） |
| POST | `/baseline/switch/jobs/{id}/cancel` | 取消 comparing/ready 任务 |
| GET | `/state` | 完整持久化状态（排障用） |

任务状态机：`comparing -> ready -> committed`；异常分支 `comparing/ready -> failed`
（重启中断、提交前复核失败）或 `-> canceled`（人工取消）。

tar 包内布局（manifest v2）：

```
BK-....tar
└── BK-..../
    ├── manifest.json     # 票号、开单代次、baseline{id,image_file,sha256,switch_seq}、
    │                     # rebase_diff_blocks、dirty_blocks、每块 sha256/偏移
    └── blocks/
        ├── block_00000005.bin
        └── block_00000011.bin
```

## 5. 换基盘 API 调用示例

```bash
B=http://127.0.0.1:8000
IMG=newbase.img
H=$(sha256sum images/$IMG | cut -d' ' -f1)

# 1) 提交（镜像不存在/尺寸不符/摘要不符/路径穿越 -> 4xx，原基盘不动）
JID=$(curl -sS -X POST -H 'Content-Type: application/json' \
  --data "{\"image_file\":\"$IMG\",\"sha256\":\"$H\"}" \
  $B/baseline/switch | jq -r .job_id)

# 2) 轮询比对进度（期间可以继续 PUT 块、POST 备份单）
curl -sS $B/baseline/switch/jobs/$JID | jq '{status, compared_blocks, total_blocks, diff_blocks}'

# 3) 有待确认单时 commit 会 409；先确认/放弃票
curl -sS -X POST $B/backup/tickets | jq -r .ticket_id      # 若需要先开单吸收数据
# curl -X POST $B/backup/tickets/<id>/confirm | /discard

# 4) 提交切换：不复制盘，只切状态
curl -sS -X POST $B/baseline/switch/jobs/$JID/commit | jq .
curl -sS $B/baseline | jq .

# 5) 新基盘下开首张票（manifest 写明基盘摘要），打包下载
T=$(curl -sS -X POST $B/backup/tickets | jq -r .ticket_id)
curl -sS -X POST $B/backup/tickets/$T/package
curl -sS $B/backup/tickets/$T/download -o $T.tar
curl -sS -X POST $B/backup/tickets/$T/confirm              # 确认后 rebase_diff 清空
```

## 6. 本地重放还原（接收端离线）

纯标准库脚本，以隔离模式运行，按「新基盘镜像 + 按确认顺序的增量 tar 包」还原整盘，
并校验每张票声明的基盘摘要与当前还原盘一致、每块内容与 manifest 摘要一致：

```bash
python3 -I scripts/replay_restore.py \
  --base images/newbase.img \
  --packages BK-xxxx.tar BK-yyyy.tar \
  --out restored.img --verify
```

造演练镜像（从运行中服务逐块拉活动盘，或本地图案生成；也支持单块破坏做核验失败演练）：

```bash
python3 -I scripts/make_base_image.py --api $B --out images/newbase.img
python3 -I scripts/make_base_image.py --blocks 256 --out images/pattern.img --set 3:hello
python3 -I scripts/make_base_image.py --corrupt images/newbase.img --block 7
```

## 7. 一键自检

```bash
# 原有增量能力回归（44 项断言）
./scripts/demo_two_rounds.sh http://127.0.0.1:8000

# 换基盘全链路（60 项断言）：核验失败、边比对边写盘、待确认单挡切换、
# 首张票块集合精确性、旧包原样下载、本地重放还原
IMAGES_DIR=./images ./scripts/demo_rebase.sh http://127.0.0.1:8000

# 并发写盘压力
python scripts/concurrency_check.py http://127.0.0.1:8000

# 硬退出/重启恢复（三进程：比对中崩溃 -> failed 可重提 -> committed 重启保留）
python3 -I scripts/restart_recovery_check.py \
  --data-dir /tmp/rd --images-dir /tmp/ri --block-count 64 --all
```

## 8. 关键设计说明

- **代次而非时钟**：每次成功写块把 `write_seq` 加一，脏块记录最后写入代次。
  票的 `opened_seq` 就是「开单时刻」，确认时基线推进到该值，不依赖系统时钟，重启语义不变。
- **切换时刻 = 比对起始代次**：提交任务时捕获 `compare_start_seq`。比对线程不持全局锁，
  与写盘并发；「比对差异」与「切换后脏块」两条通道互为兜底，并集即精确块集合（见 1.2 证明）。
- **原子状态落盘**：新基盘标识、`baseline_seq`、`rebase_diff`、任务 committed 状态在
  同一次 `state.json` 临时文件 + `os.replace` + fsync 中落地，崩溃只会看到「整次切换前」
  或「整次切换后」两种状态，不可能出现标识与差异块错配。
- **COW 快照**：开单时复制待备份块的当时内容到票目录；之后活动盘任意改写都不动快照，
  同一块待确认期间改写再多次，票内始终只有一份块数据。
- **并发模型**：单进程 + 线程池。状态变更在一把 `RLock` 的短临界区内完成；盘 I/O 与比对用
  定位读/写（`os.pread/pwrite`），打包只读快照且用每张票独立的锁，长操作不阻塞写盘。
- **可重取**：tar 成员按块号排序、固定 uid/gid/mtime/mode，同一票重复下载字节恒定；
  历史票目录与 tar 永不被换基盘动作重写。
- **旧版状态兼容**：检测到缺少换基字段的旧 `state.json` 时自动迁移补齐，旧票据/脏块语义不变。
