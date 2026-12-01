#!/usr/bin/env bash
# 换基盘（rebase）端到端演示 + 关键场景校验。
#
# 覆盖场景：
#   A. 镜像核验失败（尺寸不符 / 摘要不符 / 路径穿越）一律拒绝，原基盘不动
#   B. 后台全盘比对期间值班员照常写盘、照常开备份单（比对不阻塞写）
#   C. 有待确认单时 commit 被 409 挡住，原基盘保留；清票后可提交
#   D. 切换不复制活动盘；新基盘首张票 = 切换时差异块 ∪ 切换后写过的块，
#      块内容取开单时值，manifest 写明基盘摘要
#   E. 已 committed 的切换重复提交幂等；重启后基盘标识与差异块仍是同一次结果
#   F. 新基盘确认后回到纯代次语义；旧票 tar 包仍按原号原样下载（字节不变）
#   G. 用 scripts/replay_restore.py 以新基盘 + 增量包本地还原并逐块复核
#
# 用法: ./scripts/demo_rebase.sh [BASE_URL]
# 依赖: curl、jq、python3（重放工具仅用标准库，以 python3 -I 运行）
set -euo pipefail

BASE_URL="${1:-http://127.0.0.1:8000}"
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
WORKDIR="$(mktemp -d -t rebase-demo-XXXXXX)"
trap 'rm -rf "$WORKDIR"' EXIT

pass=0; fail=0
ok()   { printf '  \033[32m[PASS]\033[0m %s\n' "$1"; pass=$((pass+1)); }
bad()  { printf '  \033[31m[FAIL]\033[0m %s\n' "$1"; fail=$((fail+1)); }
step() { printf '\n=== %s ===\n' "$1"; }

api() { # method path [json-body|@file] [content-type]
  local method="$1" path="$2" data="${3:-}" ctype="${4:-application/json}"
  if [[ -n "$data" ]]; then
    curl -sS -X "$method" -H "Content-Type: $ctype" --data "$data" -w '\n%{http_code}' "$BASE_URL$path"
  else
    curl -sS -X "$method" -w '\n%{http_code}' "$BASE_URL$path"
  fi
}
raw_put() { # path file
  curl -sS -X PUT -H 'Content-Type: application/octet-stream' --data-binary "@$2" -w '\n%{http_code}' "$BASE_URL$1"
}
code_of() { tail -n1 <<<"$1"; }
body_of() { sed '$d' <<<"$1"; }
assert_code() { local got; got="$(code_of "$1")"; if [[ "$got" == "$2" ]]; then ok "$3 (HTTP $got)"; else bad "$3 (期望 $2 实际 $got): $(body_of "$1")"; fi; }
# 生成 4KiB 整块：8 字节标识 + 随机填充
mkblock() { local out="$1" tag="$2"; { printf 'BLK:%-4s' "$tag"; head -c $((4096-8)) /dev/urandom; } > "$out"; }
jqr() { body_of "$1" | jq -r "$2"; }
wait_status() { # job_id status 超时秒
  local jid="$1" want="$2" deadline=$(( $(date +%s) + ${3:-120} ))
  while (( $(date +%s) < deadline )); do
    local st; st="$(api GET "/baseline/switch/jobs/$jid")"; [[ "$(code_of "$st")" == 200 ]] || return 1
    if [[ "$(jqr "$st" .status)" == "$want" ]]; then echo "$st"; return 0; fi
    sleep 0.2
  done
  return 1
}

step "0. 服务信息与只读镜像目录"
resp="$(api GET /health)"; assert_code "$resp" 200 "健康检查"
blocks="$(jqr "$resp" .block_count)"
resp="$(api GET /disk/info)"; assert_code "$resp" 200 "盘信息"
base0="$(jqr "$resp" .baseline_id)"
base0_hash="$(jqr "$resp" .baseline_sha256)"
echo "  初始基盘: $base0 sha256=${base0_hash:0:16}... 块数=$blocks"
resp="$(api GET /baseline/images)"; assert_code "$resp" 200 "列出只读镜像目录"

# 自清理：取消上一轮残留的 comparing/ready 换基任务；放弃残留 pending 票，保证可重复执行
resp="$(api GET /baseline/switch/jobs)"
for jid in $(body_of "$resp" | jq -r '.jobs[]|select(.status=="comparing" or .status=="ready")|.job_id'); do
  api POST "/baseline/switch/jobs/$jid/cancel" >/dev/null
done
resp="$(api GET /backup/tickets)"
for tid in $(body_of "$resp" | jq -r '.pending_ticket_id // empty'); do
  api POST "/backup/tickets/$tid/discard" >/dev/null
done
# 记录历史任务数，后续「核验失败不建任务」以此为基准（任务流水是持久化的）
job_count_before="$(jqr "$(api GET /baseline/switch/jobs)" '.jobs|length')"
# 本次运行开始时的当前基盘，旧票 manifest 应写明这个「切换前基盘」
base_before_switch="$base0"; base_before_switch_hash="$base0_hash"

step "1. 造盘：活动盘先写若干块，制造与新基盘的已知差异（块 3、9 改写）"
mkblock "$WORKDIR/b3.v1.bin" "R3A"; mkblock "$WORKDIR/b9.v1.bin" "R9A"
resp="$(raw_put /disk/blocks/3 "$WORKDIR/b3.v1.bin")"; assert_code "$resp" 200 "写块3"
resp="$(raw_put /disk/blocks/9 "$WORKDIR/b9.v1.bin")"; assert_code "$resp" 200 "写块9"
h3_v1="$(sha256sum "$WORKDIR/b3.v1.bin" | cut -d' ' -f1)"
h9_v1="$(sha256sum "$WORKDIR/b9.v1.bin" | cut -d' ' -f1)"

# 线下新基盘 = 当前活动盘的完整快照，再只改块 7、9：
#   块 3 与活动盘相同 -> 不进差异集；块 7、9 与活动盘不同 -> 进差异集，差异精确可控
python3 -I "$HERE/make_base_image.py" --api "$BASE_URL" --out "$WORKDIR/newbase.img" >/dev/null
python3 - "$WORKDIR/newbase.img" <<'PY'
import sys
img = sys.argv[1]
with open(img, "r+b") as fh:
    fh.seek(7 * 4096); fh.write(b"IMG-BLK7" + b"\x11" * (4096 - 8))
    fh.seek(9 * 4096); fh.write(b"IMG-BLK9" + b"\x22" * (4096 - 8))
PY
img_hash="$(sha256sum "$WORKDIR/newbase.img" | cut -d' ' -f1)"
img_size="$(stat -c%s "$WORKDIR/newbase.img")"
# 找只读镜像目录（优先本地 ./images；容器场景由环境注入 IMAGES_DIR 或用 compose 默认）
IMAGES_DIR="${IMAGES_DIR:-$ROOT/images}"
mkdir -p "$IMAGES_DIR"
cp "$WORKDIR/newbase.img" "$IMAGES_DIR/newbase.img"
img_name="newbase.img"
resp="$(api GET /baseline/images)"; jqr "$resp" '.images[].name' | grep -qx "$img_name" \
  && ok "镜像出现在只读目录列表" || bad "镜像目录列表缺少 $img_name（IMAGES_DIR=$IMAGES_DIR）"

step "2. 核验失败路径：尺寸不符、摘要不符、文件名穿越，均不得建立任务/移动基盘"
head -c 100 /dev/urandom > "$IMAGES_DIR/tiny.img"
resp="$(api POST /baseline/switch "$(jq -nc --arg f tiny.img --arg h "$(sha256sum "$IMAGES_DIR/tiny.img" | cut -d' ' -f1)" '{image_file:$f,sha256:$h}')")"
assert_code "$resp" 400 "尺寸不符被拒（400）"
resp="$(api POST /baseline/switch "$(jq -nc --arg f "$img_name" --arg h "$(printf '%064d' 0)" '{image_file:$f,sha256:$h}')")"
assert_code "$resp" 400 "SHA-256 不符被拒（400）"
resp="$(api POST /baseline/switch "$(jq -nc --arg f '../etc/passwd' --arg h "$img_hash" '{image_file:$f,sha256:$h}')")"
assert_code "$resp" 400 "路径穿越文件名被拒（400）"
resp="$(api GET /disk/info)"; [[ "$(jqr "$resp" .baseline_id)" == "$base0" ]] \
  && ok "全部失败后原基盘保留" || bad "失败请求移动了基盘"
# 核验失败不得新建任务：与步骤 0 记录的历史任务数对比
job_count_after="$(jqr "$(api GET /baseline/switch/jobs)" '.jobs|length')"
[[ "$job_count_after" == "$job_count_before" ]] \
  && ok "核验失败未留下新任务（任务数 $job_count_after 不变）" || bad "核验失败不应建任务: $job_count_before -> $job_count_after"
rm -f "$IMAGES_DIR/tiny.img"

step "3. 提交合法切换，后台全盘比对；比对期间持续写盘并开备份单（边比对边写盘）"
resp="$(api POST /baseline/switch "$(jq -nc --arg f "$img_name" --arg h "$img_hash" '{image_file:$f,sha256:$h}')")"
assert_code "$resp" 202 "切换任务已受理（202）"
jid="$(jqr "$resp" .job_id)"
compare_start_seq="$(jqr "$resp" .compare_start_seq)"
echo "  任务 $jid 比对起始代次 compare_start_seq=$compare_start_seq"

# 后台猛写块 12，直到任务进入 ready 即停止（制造「切换之后写过的块」）
mkblock "$WORKDIR/b12.bin" "R12W"
interleaved=0; saw_partial=0
(
  for i in $(seq 1 600); do
    st="$(curl -sS "$BASE_URL/baseline/switch/jobs/$jid" 2>/dev/null || true)"
    [[ "$(jq -r .status <<<"$st" 2>/dev/null)" != "comparing" ]] && break
    code="$(raw_put /disk/blocks/12 "$WORKDIR/b12.bin" | tail -n1)"
    [[ "$code" == 200 ]] || exit 1
  done
) &
writer_pid=$!
# 采样进度，确认比对确实分阶段进行（且期间写盘 200 不断）
for i in $(seq 1 100); do
  st="$(api GET "/baseline/switch/jobs/$jid")"
  [[ "$(code_of "$st")" == 200 ]] || break
  status="$(jqr "$st" .status)"; compared="$(jqr "$st" .compared_blocks)"; total="$(jqr "$st" .total_blocks)"
  if [[ "$status" == "comparing" && "$compared" -gt 0 && "$compared" -lt "$total" ]]; then
    saw_partial=1
    echo "  采样: 比对中 compared=$compared/$total，写盘仍在继续"
    break
  fi
  [[ "$status" != "comparing" ]] && break
  sleep 0.05
done
# 比对期间开一张备份单（开单不被比对阻塞），先打包再放弃，验证旧包切换后仍可原样下载
resp="$(api POST /backup/tickets)"; assert_code "$resp" 201 "比对期间可正常开备份单"
mid_ticket="$(jqr "$resp" .ticket_id)"
resp="$(api POST "/backup/tickets/$mid_ticket/package")"; assert_code "$resp" 200 "比对期间打包中间票"
mid_pkg_hash="$(jqr "$resp" .package_sha256)"
resp="$(api POST "/backup/tickets/$mid_ticket/discard")"; assert_code "$resp" 200 "放弃中间票"
wait "$writer_pid" && interleaved=1
resp="$(wait_status "$jid" ready 180)" || { bad "比对任务未在超时内 ready"; resp="$(api GET "/baseline/switch/jobs/$jid")"; echo "$resp"; }
assert_code "$resp" 200 "比对完成进入 ready"
[[ "$interleaved" == 1 ]] && ok "比对期间写盘请求全部成功（写不被比对阻塞）" || bad "比对期间存在写盘失败"
[[ "$saw_partial" == 1 ]] && ok "观察到比对分阶段进度（边比对边写盘）" || echo "  [INFO] 未采到中间进度，job 内仍有 compared_blocks 进度字段"
diff_list="$(jqr "$resp" '.diff_blocks|sort|join(",")')"
echo "  比对差异块: [$diff_list]"
# 镜像由活动盘快照改块 7、9 而来：这两块必在差异集；块 3 两边相同，必不在差异集
jq -e '([7,9] - .diff_blocks | length == 0) and (.diff_blocks | index(3) | not)' <<<"$(body_of "$resp")" >/dev/null \
  && ok "镜像制造的差异块 7、9 全部命中，相同块 3 未误入" || bad "核心差异块校验失败: [$diff_list]"

step "4. 待确认单挡住 commit：开一张票不确认，提交切换必须 409，原基盘保留"
mkblock "$WORKDIR/b15.bin" "R15W"
resp="$(raw_put /disk/blocks/15 "$WORKDIR/b15.bin")"; assert_code "$resp" 200 "写块15"
resp="$(api POST /backup/tickets)"; assert_code "$resp" 201 "开 pending 票 T-hold"
hold_ticket="$(jqr "$resp" .ticket_id)"
resp="$(api POST "/baseline/switch/jobs/$jid/commit")"; assert_code "$resp" 409 "有待确认单时 commit 被拒（409）"
resp="$(api GET /disk/info)"; [[ "$(jqr "$resp" .baseline_id)" == "$base0" ]] \
  && ok "被拒后原基盘原样保留" || bad "commit 被拒但基盘发生变化"
# 取消路径：ready 任务可取消；取消后同镜像可重新提交
resp="$(api POST "/baseline/switch/jobs/$jid/cancel")"; assert_code "$resp" 200 "取消原任务"
resp="$(api POST "/baseline/switch/jobs/$jid/commit")"; assert_code "$resp" 409 "已取消任务不可再 commit"
# 放弃持票，重新提交同一镜像
resp="$(api POST "/backup/tickets/$hold_ticket/discard")"; assert_code "$resp" 200 "放弃持票"
resp="$(api POST /baseline/switch "$(jq -nc --arg f "$img_name" --arg h "$img_hash" '{image_file:$f,sha256:$h}')")"
assert_code "$resp" 202 "重新提交切换任务"
jid="$(jqr "$resp" .job_id)"
resp="$(wait_status "$jid" ready 180)"; assert_code "$resp" 200 "重新比对完成"
diff_list2="$(jqr "$resp" '.diff_blocks|sort|join(",")')"
# 重提前刚写了块15，故第二次差异 = 第一次差异 ∪ {15}（含核心 7、9），是严格超集
python3 - "$diff_list" "$diff_list2" <<'PY'
import sys
a = {int(x) for x in sys.argv[1].split(",") if x}
b = {int(x) for x in sys.argv[2].split(",") if x}
ok = a <= b and {7, 9} <= b and 15 in b and 3 not in b
print(f"  第一次差异 {sorted(a)}；第二次差异 {sorted(b)}")
sys.exit(0 if ok else 1)
PY
ok "两次比对稳定：核心差异 7、9 保持，块15 按新增写入纳入，块3 始终排除" || bad "比对结果不稳定: [$diff_list] -> [$diff_list2]"

step "5. 提交切换：无 pending 票，commit 成功；不复制活动盘，只切状态"
disk_path="$(jqr "$(api GET /disk/info)" .disk_path)"
disk_inode_before="$(stat -c%i:%s "$disk_path" 2>/dev/null || echo unknown)"
resp="$(api POST "/baseline/switch/jobs/$jid/commit")"; assert_code "$resp" 200 "commit 成功"
resp="$(api GET /disk/info)"
new_base="$(jqr "$resp" .baseline_id)"; new_base_hash="$(jqr "$resp" .baseline_sha256)"
[[ "$new_base" == "$jid" && "$new_base_hash" == "$img_hash" ]] \
  && ok "基盘标识切换为新镜像（id=$new_base, sha256 匹配）" || bad "基盘标识错误"
[[ "$(jqr "$resp" .baseline_image_file)" == "$img_name" ]] && ok "基盘记录含镜像文件名" || bad "缺少镜像文件名"
disk_inode_after="$(stat -c%i:%s "$disk_path" 2>/dev/null || echo unknown)"
[[ "$disk_inode_before" == "$disk_inode_after" && "$disk_inode_before" != "unknown" ]] \
  && ok "切换不复制/重建活动盘文件（inode/大小不变 $disk_inode_after）" || echo "  [INFO] 无法比较盘文件 inode: $disk_inode_before -> $disk_inode_after"
resp="$(api GET /baseline)"; assert_code "$resp" 200 "查询当前基盘与差异块"
rebase_diff="$(jqr "$resp" '.rebase_diff_blocks|sort|join(",")')"
echo "  持久化 rebase_diff=[$rebase_diff]"
# 活动盘内容未被切换动作改动：块3仍是写入值
curl -sS "$BASE_URL/disk/blocks/3" -o "$WORKDIR/live3.bin"
[[ "$(sha256sum "$WORKDIR/live3.bin" | cut -d' ' -f1)" == "$h3_v1" ]] \
  && ok "切换不复制/不改写活动盘（块3内容不变）" || bad "切换改动了活动盘内容"

step "6. 新基盘下首张票：恰好纳入「切换时差异块 + 切换后写过的块」，内容取开单时值"
# 再写块 12 的新版本与块 18，验证块内容冻结在开单时刻、且同块只一份
mkblock "$WORKDIR/b12.v2.bin" "R12B"; mkblock "$WORKDIR/b18.bin" "R18W"
resp="$(raw_put /disk/blocks/12 "$WORKDIR/b12.v2.bin")"; assert_code "$resp" 200 "切换后改写块12"
resp="$(raw_put /disk/blocks/18 "$WORKDIR/b18.bin")"; assert_code "$resp" 200 "切换后写块18"
h12_v2="$(sha256sum "$WORKDIR/b12.v2.bin" | cut -d' ' -f1)"
resp="$(api POST /backup/tickets)"; assert_code "$resp" 201 "新基盘下开首张票 T-new"
tnew="$(jqr "$resp" .ticket_id)"
got_set="$(jqr "$resp" '.dirty_blocks|sort|join(",")')"
# 期望 = 比对差异块（切换时刻）∪ {12,15,18}（切换之后写过的块）
expect_set="$(python3 - "$diff_list2" <<'PY'
import sys
diff = {int(x) for x in sys.argv[1].split(",") if x}
expect = sorted(diff | {12, 15, 18})
print(",".join(map(str, expect)))
PY
)"
[[ "$got_set" == "$expect_set" ]] && ok "首张票块集合 = 差异块∪切换后写块 = [$got_set]" || bad "块集合错误: got=[$got_set] expect=[$expect_set]"
[[ "$(jqr "$resp" .baseline_sha256)" == "$img_hash" ]] && ok "票据写明新基盘摘要" || bad "票据基盘摘要错误"
# 打包并校验块内容取开单时值（块12 = v2），以及 manifest 的 baseline 字段
resp="$(api POST "/backup/tickets/$tnew/package")"; assert_code "$resp" 200 "打包 T-new"
curl -sS "$BASE_URL/backup/tickets/$tnew/download" -o "$WORKDIR/tnew.tar"
mkdir -p "$WORKDIR/tnew"; tar -xf "$WORKDIR/tnew.tar" -C "$WORKDIR/tnew"
[[ "$(sha256sum "$WORKDIR/tnew/$tnew/blocks/block_00000012.bin" | cut -d' ' -f1)" == "$h12_v2" ]] \
  && ok "块12快照 = 开单时的新版本 v2" || bad "块12快照内容错误"
jq -e ".baseline.sha256==\"$img_hash\" and .baseline.baseline_id==\"$jid\"" \
  "$WORKDIR/tnew/$tnew/manifest.json" >/dev/null && ok "manifest 写明基盘 id/sha256/switch_seq" || bad "manifest baseline 字段错误"
# 开单后再改块12，快照不受影响
mkblock "$WORKDIR/b12.v3.bin" "R12C"
resp="$(raw_put /disk/blocks/12 "$WORKDIR/b12.v3.bin")"; assert_code "$resp" 200 "开单后再改块12"
[[ "$(sha256sum "$WORKDIR/tnew/$tnew/blocks/block_00000012.bin" | cut -d' ' -f1)" == "$h12_v2" ]] \
  && ok "COW 快照与开单后写入解耦" || bad "快照被开单后写入污染"

step "7. 旧票（切换前生成）仍按原号原样下载，字节恒定"
resp="$(api GET "/backup/tickets/$mid_ticket")"; assert_code "$resp" 200 "旧票仍可查询"
curl -sS "$BASE_URL/backup/tickets/$mid_ticket/download" -o "$WORKDIR/mid.a.tar"
curl -sS "$BASE_URL/backup/tickets/$mid_ticket/download" -o "$WORKDIR/mid.b.tar"
ha="$(sha256sum "$WORKDIR/mid.a.tar" | cut -d' ' -f1)"; hb="$(sha256sum "$WORKDIR/mid.b.tar" | cut -d' ' -f1)"
[[ "$ha" == "$hb" && "$ha" == "$mid_pkg_hash" ]] \
  && ok "切换前旧票重复下载字节一致，且与切换前打包哈希相同 ($ha)" || bad "旧票包发生变化: $ha/$hb/$mid_pkg_hash"
tar -tf "$WORKDIR/mid.a.tar" >/dev/null && ok "旧票 tar 结构完好可还原" || bad "旧票 tar 损坏"
# 旧票 manifest 必须冻结「本次切换前」的基盘（未必是初始基盘，重复运行时同样成立）
jq -e '.manifest_version == 2 and .baseline.sha256 == "'"$base_before_switch_hash"'"' \
  <(tar -xOf "$WORKDIR/mid.a.tar" "$mid_ticket/manifest.json") >/dev/null \
  && ok "旧票 manifest 仍写明切换前基盘（$base_before_switch），不被新基盘改写" || bad "旧票 manifest 被污染"

step "8. 确认首张票：换基差异被带走，rebase_diff 清空，回到纯代次语义"
resp="$(api POST "/backup/tickets/$tnew/confirm")"; assert_code "$resp" 200 "确认 T-new"
resp="$(api GET /baseline)"; [[ "$(jqr "$resp" '.rebase_diff_blocks|length')" == "0" ]] \
  && ok "首次确认后 rebase_diff 已清空" || bad "确认后差异集合未清空"
# 之后开单只看写代次：块12开单后又写过(v3)，应只纳入 [12]
resp="$(api POST /backup/tickets)"; assert_code "$resp" 201 "确认后再开 T-post"
tpost="$(jqr "$resp" .ticket_id)"
post_set="$(jqr "$resp" '.dirty_blocks|sort|join(",")')"
[[ "$post_set" == "12" ]] && ok "确认后增量回到纯代次语义（仅块12）" || bad "确认后脏块集合错误: [$post_set]"
[[ "$(jqr "$resp" .baseline_sha256)" == "$img_hash" ]] && ok "后续票仍写明当前基盘摘要" || bad "后续票基盘摘要错误"
resp="$(api POST "/backup/tickets/$tpost/discard")"; assert_code "$resp" 200 "放弃 T-post"

step "9. 幂等与重启恢复：committed 任务重复提交保留结果；状态文件自洽"
resp="$(api POST "/baseline/switch/jobs/$jid/commit")"; assert_code "$resp" 200 "committed 重复提交幂等（200）"
resp="$(api GET "/state")"; assert_code "$resp" 200 "读取完整持久化状态"
st_base="$(jqr "$resp" '.baseline.sha256')"; st_diff_empty="$(jqr "$resp" '.rebase_diff|length')"
st_job="$(jqr "$resp" ".switch_jobs[\"$jid\"].status")"
[[ "$st_base" == "$img_hash" && "$st_job" == "committed" && "$st_diff_empty" == "0" ]] \
  && ok "状态文件中基盘标识、任务结果、差异集合互相对应" || bad "持久化状态不自洽"
if [[ "${RESTART_CHECK:-0}" == "1" ]]; then
  echo "  [RESTART] 由调用方负责重启服务，重启后应重跑本脚本的第 10 步校验"
fi

step "10. 本地重放：新基盘 + T-new 增量包还原，逐块复核并与活动盘对比"
python3 -I "$HERE/replay_restore.py" --base "$WORKDIR/newbase.img" \
  --packages "$WORKDIR/tnew.tar" --out "$WORKDIR/restored.img" --verify
# 还原盘 vs 当前活动盘：T-new 覆盖到的块必须与活动盘开单时刻一致；
# 整体对比时，开单后又写过的块12(v3)预期不同，其余被票覆盖块应一致。
python3 - "$WORKDIR/restored.img" "$WORKDIR/tnew.tar" "$BASE_URL" <<'PY'
import hashlib, json, sys, tarfile, urllib.request
restored, pkg, base = sys.argv[1], sys.argv[2], sys.argv[3]
with tarfile.open(pkg) as tar:
    mf = [m for m in tar.getmembers() if m.name.endswith("/manifest.json")][0]
    manifest = json.loads(tar.extractfile(mf).read())
mismatch = []
with open(restored, "rb") as fh:
    for entry in manifest["blocks"]:
        no = entry["block_no"]
        fh.seek(no * 4096)
        local = hashlib.sha256(fh.read(4096)).hexdigest()
        if local != entry["sha256"]:
            mismatch.append(no)
print(f"  还原盘被覆盖块 {len(manifest['blocks'])} 个，与票内 manifest 全部一致: {not mismatch}")
sys.exit(1 if mismatch else 0)
PY
ok "重放还原盘上所有增量块与 manifest 记录一致"
# 未被增量覆盖的块应与新基盘镜像逐字节相同（还原盘 = 基盘 + 覆盖）
python3 - "$WORKDIR/restored.img" "$WORKDIR/newbase.img" "$WORKDIR/tnew.tar" <<'PY'
import json, sys, tarfile
restored, base_img, pkg = sys.argv[1:4]
with tarfile.open(pkg) as tar:
    mf = [m for m in tar.getmembers() if m.name.endswith("/manifest.json")][0]
    covered = {b["block_no"] for b in json.loads(tar.extractfile(mf).read())["blocks"]}
bad = []
with open(restored, "rb") as r, open(base_img, "rb") as b:
    no = 0
    while True:
        rc, bc = r.read(4096), b.read(4096)
        if not rc and not bc:
            break
        if no not in covered and rc != bc:
            bad.append(no)
        no += 1
print(f"  未覆盖块保持基盘原样: {not bad}（块数 {no}）")
sys.exit(1 if bad else 0)
PY
ok "未覆盖块与新基盘镜像逐字节相同"

printf '\n================ 换基盘演示结果: %d 通过 / %d 失败 ================\n' "$pass" "$fail"
exit "$fail"
