#!/usr/bin/env bash
# 清空本地数据目录（盘文件、状态、全部备份单快照），回到首次启动状态。
# 用法: ./scripts/reset_data.sh [DATA_DIR]
set -euo pipefail
DATA_DIR="${1:-$(dirname "$0")/../data}"
read -r -p "确认删除 $DATA_DIR 下的全部盘与备份数据？输入 yes 继续: " ans
[[ "$ans" == "yes" ]] || { echo "已取消"; exit 1; }
rm -rf "$DATA_DIR"
echo "已清空 $DATA_DIR，下次启动会重新预置基盘"
