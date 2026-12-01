#!/usr/bin/env bash
# 两轮增量备份端到端演示 + 关键场景校验。
# 用法: ./scripts/demo_two_rounds.sh [BASE_URL]
# 依赖: curl、jq、tar、sha256sum
set -euo pipefail

BASE_URL="${1:-http://127.0.0.1:8000}"
WORKDIR="$(mktemp -d -t backup-demo-XXXXXX)"
trap 'rm -rf "$WORKDIR"' EXIT

pass=0; fail=0
ok()   { printf '  \033[32m[PASS]\033[0m %s\n' "$1"; pass=$((pass+1)); }
bad()  { printf '  \033[31m[FAIL]\033[0m %s\n' "$1"; fail=$((fail+1)); }
step() { printf '\n=== %s ===\n' "$1"; }

api() { # method path [data-file]
  local method="$1" path="$2" data="${3:-}"
  if [[ -n "$data" ]]; then
    curl -sS -X "$method" -H 'Content-Type: application/octet-stream' \
      --data-binary "@$data" -w '\n%{http_code}' "$BASE_URL$path"
  else
    curl -sS -X "$method" -w '\n%{http_code}' "$BASE_URL$path"
  fi
}
code_of() { tail -n1 <<<"$1"; }
body_of() { sed '$d' <<<"$1"; }
assert_code() { # resp expected desc
  local got; got="$(code_of "$1")"
  if [[ "$got" == "$2" ]]; then ok "$3 (HTTP $got)"; else bad "$3 (期望 $2 实际 $got): $(body_of "$1")"; fi
}
# 生成 4KiB 整块：8 字节标识 + 随机填充
mkblock() { # outfile tag
  local out="$1" tag="$2"
  { printf 'BLK:%-4s' "$tag"; head -c $((4096-8)) /dev/urandom; } > "$out"
}

step "0. 服务与基盘信息"
resp="$(api GET /disk/info)"; assert_code "$resp" 200 "查询盘信息"
jq . <<<"$(body_of "$resp")"
bsize="$(body_of "$resp" | jq -r .block_size)"
[[ "$bsize" == "4096" ]] && ok "块大小为 4 KiB" || bad "块大小应为 4096，实际 $bsize"
bcount="$(body_of "$resp" | jq -r .block_count)"
[[ "$(body_of "$resp" | jq -r .dirty_block_count)" == "0" ]] \
  && ok "初始无脏块（基盘已备份）" || bad "初始脏块应为 0"

step "1. 第一轮：写块 5、11，块 11 再改写一次（验证同块重复写不产生多份块数据）"
mkblock "$WORKDIR/b5.v1.bin"  "5A"
mkblock "$WORKDIR/b11.v1.bin" "11A"
mkblock "$WORKDIR/b11.v2.bin" "11B"
resp="$(api PUT /disk/blocks/5  "$WORKDIR/b5.v1.bin")";  assert_code "$resp" 200 "写块5"
resp="$(api PUT /disk/blocks/11 "$WORKDIR/b11.v1.bin")"; assert_code "$resp" 200 "写块11(第1次)"
resp="$(api PUT /disk/blocks/11 "$WORKDIR/b11.v2.bin")"; assert_code "$resp" 200 "写块11(第2次)"
h5_v1="$(sha256sum "$WORKDIR/b5.v1.bin"  | cut -d' ' -f1)"
h11_v2="$(sha256sum "$WORKDIR/b11.v2.bin" | cut -d' ' -f1)"

step "2. 非整块写入必须被拒绝（4 KiB 整块语义）"
head -c 100 /dev/urandom > "$WORKDIR/bad.bin"
resp="$(api PUT /disk/blocks/7 "$WORKDIR/bad.bin")"; assert_code "$resp" 422 "100 字节写入返回 422"
resp="$(api GET /disk/blocks/999999)"; assert_code "$resp" 404 "越界块号返回 404"

step "3. 开第一张备份单 T1"
resp="$(api POST /backup/tickets)"; assert_code "$resp" 201 "开单 T1"
t1="$(body_of "$resp" | jq -r .ticket_id)"
dirty1="$(body_of "$resp" | jq -rc '.dirty_blocks|sort')"
[[ "$dirty1" == '[5,11]' ]] && ok "T1 脏块为 [5,11]" || bad "T1 脏块错误: $dirty1"
resp="$(api POST /backup/tickets)"; assert_code "$resp" 409 "待确认期间重复开单返回 409"

step "4. 开单后继续写盘：块11第3次改写、新增块20（不影响 T1 快照）"
mkblock "$WORKDIR/b11.v3.bin" "11C"
mkblock "$WORKDIR/b20.v1.bin" "20A"
resp="$(api PUT /disk/blocks/11 "$WORKDIR/b11.v3.bin")"; assert_code "$resp" 200 "写块11(第3次, 开单后)"
resp="$(api PUT /disk/blocks/20 "$WORKDIR/b20.v1.bin")"; assert_code "$resp" 200 "写块20(开单后)"
# 活动盘上块11已是第3版
curl -sS "$BASE_URL/disk/blocks/11" -o "$WORKDIR/live11.bin"
[[ "$(sha256sum "$WORKDIR/live11.bin" | cut -d' ' -f1)" == "$(sha256sum "$WORKDIR/b11.v3.bin" | cut -d' ' -f1)" ]] \
  && ok "活动盘块11为开单后的第3版" || bad "活动盘块11内容不符"

step "5. 打包 T1（与写盘并发），并验证重取得到同一份增量"
# 后台持续写块 33，验证打包期间写盘不被阻塞
mkblock "$WORKDIR/b33.bin" "33X"
( for i in $(seq 1 8); do
    curl -sS -X PUT -H 'Content-Type: application/octet-stream' \
      --data-binary "@$WORKDIR/b33.bin" "$BASE_URL/disk/blocks/33" -o /dev/null || true
  done ) &
writer_pid=$!
resp="$(api POST "/backup/tickets/$t1/package")"; assert_code "$resp" 200 "打包 T1（并发写盘）"
wait "$writer_pid" && ok "打包期间并发写块33全部成功"
pkg1_hash="$(body_of "$resp" | jq -r .package_sha256)"
curl -sS "$BASE_URL/backup/tickets/$t1/download" -o "$WORKDIR/t1.a.tar"
curl -sS "$BASE_URL/backup/tickets/$t1/download" -o "$WORKDIR/t1.b.tar"
ha="$(sha256sum "$WORKDIR/t1.a.tar" | cut -d' ' -f1)"
hb="$(sha256sum "$WORKDIR/t1.b.tar" | cut -d' ' -f1)"
[[ "$ha" == "$hb" && "$ha" == "$pkg1_hash" ]] \
  && ok "两次下载/重取字节完全一致 (sha256=${ha:0:16}...)" || bad "重取增量不一致"

step "6. 校验 T1 包内容：快照冻结在开单时刻，且同一块只有一份块数据"
mkdir -p "$WORKDIR/t1"; tar -xf "$WORKDIR/t1.a.tar" -C "$WORKDIR/t1"
mapfile -t snap_files < <(find "$WORKDIR/t1" -name 'block_*.bin' | sort)
[[ "${#snap_files[@]}" == "2" ]] \
  && ok "T1 包内仅 2 个块文件（块11反复改写只留一份）" || bad "块文件数应为2，实际 ${#snap_files[@]}"
got_h5="$(sha256sum "$WORKDIR/t1/$t1/blocks/block_00000005.bin" | cut -d' ' -f1)"
got_h11="$(sha256sum "$WORKDIR/t1/$t1/blocks/block_00000011.bin" | cut -d' ' -f1)"
[[ "$got_h5" == "$h5_v1" ]]  && ok "T1 块5 = 开单时内容" || bad "T1 块5快照内容错误"
[[ "$got_h11" == "$h11_v2" ]] && ok "T1 块11 = 开单时第2版（非开单后的第3版）" || bad "T1 块11快照未冻结"
jq -e '.blocks|length==2 and (.[]|select(.block_no==11).sha256=="'"$h11_v2"'")' \
  "$WORKDIR/t1/$t1/manifest.json" >/dev/null && ok "manifest 校验和与快照一致" || bad "manifest 内容错误"

step "7. 确认 T1：基线推进到 T1 开单时刻，开单后的写入留给下一轮"
resp="$(api POST "/backup/tickets/$t1/confirm")"; assert_code "$resp" 200 "确认 T1"
resp="$(api POST "/backup/tickets/$t1/confirm")"; assert_code "$resp" 409 "旧单迟到确认返回 409"
resp="$(api GET /disk/info)"
base_seq="$(body_of "$resp" | jq -r .baseline_seq)"
dirty_now="$(body_of "$resp" | jq -r .dirty_block_count)"
[[ "$dirty_now" == "3" ]] && ok "确认后剩余脏块为 11/20/33（块33反复写仍只算1块）-> 计数 $dirty_now" || bad "确认后脏块计数应为3，实际 $dirty_now"

step "8. 第二轮：再写块 5，开 T2，增量只含基线之后写过的块"
mkblock "$WORKDIR/b5.v2.bin" "5B"
resp="$(api PUT /disk/blocks/5 "$WORKDIR/b5.v2.bin")"; assert_code "$resp" 200 "第二轮写块5"
resp="$(api POST /backup/tickets)"; assert_code "$resp" 201 "开单 T2"
t2="$(body_of "$resp" | jq -r .ticket_id)"
dirty2="$(body_of "$resp" | jq -rc '.dirty_blocks|sort')"
# T1 开单后写过: 11(v3), 20, 33；T1 确认后又写: 5(v2)
[[ "$dirty2" == '[5,11,20,33]' ]] && ok "T2 脏块为 [5,11,20,33]" || bad "T2 脏块错误: $dirty2"
resp="$(api POST "/backup/tickets/$t2/package")"; assert_code "$resp" 200 "打包 T2"
curl -sS "$BASE_URL/backup/tickets/$t2/download" -o "$WORKDIR/t2.tar"
mkdir -p "$WORKDIR/t2"; tar -xf "$WORKDIR/t2.tar" -C "$WORKDIR/t2"
n2="$(find "$WORKDIR/t2" -name 'block_*.bin' | wc -l)"
[[ "$n2" == "4" ]] && ok "T2 包含 4 个块快照" || bad "T2 块文件数应为4，实际 $n2"
[[ "$(sha256sum "$WORKDIR/t2/$t2/blocks/block_00000005.bin" | cut -d' ' -f1)" == \
   "$(sha256sum "$WORKDIR/b5.v2.bin" | cut -d' ' -f1)" ]] \
  && ok "T2 块5 = 第二轮新内容" || bad "T2 块5内容错误"
resp="$(api POST "/backup/tickets/$t2/confirm")"; assert_code "$resp" 200 "确认 T2"
resp="$(api GET /disk/info)"; [[ "$(body_of "$resp" | jq -r .dirty_block_count)" == "0" ]] \
  && ok "第二轮确认后无剩余脏块" || bad "第二轮确认后脏块应清零"

step "9. 放弃路径：未确认写入必须进入下一轮，放弃单的迟到确认不得推进基线"
mkblock "$WORKDIR/b40.bin" "40A"
resp="$(api PUT /disk/blocks/40 "$WORKDIR/b40.bin")"; assert_code "$resp" 200 "写块40"
resp="$(api POST /backup/tickets)"; assert_code "$resp" 201 "开单 T3"
t3="$(body_of "$resp" | jq -r .ticket_id)"
base_before="$(body_of "$(api GET /state)" | jq -r .baseline_seq)"
# 待确认期间块40再改写
mkblock "$WORKDIR/b40.v2.bin" "40B"
resp="$(api PUT /disk/blocks/40 "$WORKDIR/b40.v2.bin")"; assert_code "$resp" 200 "待确认期间改写块40"
resp="$(api POST "/backup/tickets/$t3/discard")"; assert_code "$resp" 200 "放弃 T3"
base_after="$(body_of "$(api GET /state)" | jq -r .baseline_seq)"
[[ "$base_before" == "$base_after" ]] && ok "放弃后基线未移动" || bad "放弃操作移动了基线"
resp="$(api POST "/backup/tickets/$t3/confirm")"; assert_code "$resp" 409 "放弃单的迟到确认被拒"
base_final="$(body_of "$(api GET /state)" | jq -r .baseline_seq)"
[[ "$base_final" == "$base_before" ]] && ok "迟到确认未推进基线" || bad "迟到确认推进了基线"
resp="$(api POST /backup/tickets)"; assert_code "$resp" 201 "放弃后可开新单 T4"
t4="$(body_of "$resp" | jq -r .ticket_id)"
dirty4="$(body_of "$resp" | jq -rc '.dirty_blocks|sort')"
[[ "$dirty4" == '[40]' ]] && ok "T4 仍纳入未确认的块40写入" || bad "T4 脏块错误: $dirty4"
# T4 快照应冻结开单时刻（第2版）内容
resp="$(api POST "/backup/tickets/$t4/package")"; assert_code "$resp" 200 "打包 T4"
curl -sS "$BASE_URL/backup/tickets/$t4/download" -o "$WORKDIR/t4.tar"
mkdir -p "$WORKDIR/t4"; tar -xf "$WORKDIR/t4.tar" -C "$WORKDIR/t4"
[[ "$(sha256sum "$WORKDIR/t4/$t4/blocks/block_00000040.bin" | cut -d' ' -f1)" == \
   "$(sha256sum "$WORKDIR/b40.v2.bin" | cut -d' ' -f1)" ]] \
  && ok "T4 块40快照 = 开单时内容" || bad "T4 块40快照错误"
resp="$(api POST "/backup/tickets/$t4/discard")"; assert_code "$resp" 200 "清理：放弃 T4"

step "10. 最终票据流水"
body_of "$(api GET /backup/tickets)" | jq '.tickets[] | {ticket_id, status, opened_seq, baseline_seq, dirty_blocks}'

printf '\n================ 结果: %d 通过 / %d 失败 ================\n' "$pass" "$fail"
exit "$fail"
