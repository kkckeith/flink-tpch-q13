#!/usr/bin/env bash
# ============================================================
# 编译 TPC-H dbgen（在 WSL Ubuntu 中运行）
# 用法：bash /mnt/e/course_file/ip/docs/build_dbgen.sh
#
# 说明：
#   - 源码从项目 tools/ 复制到 WSL 原生盘再编译（避免 /mnt/e 上的 I/O 与权限问题）
#   - 用 CC 包装器追加兼容参数，不改动官方 makefile 的转义结构
#   - Ubuntu 26.04 的 gcc 15 默认 gnu23，老代码需降级到 gnu89 + -fcommon
# ============================================================
set -u

SRC=/mnt/e/course_file/ip/tools/tpch-dbgen-master
DST="$HOME/tpch-dbgen"

if [ ! -d "$SRC" ]; then
  echo "[FAIL] 未找到源码目录：$SRC"
  exit 1
fi

printf '\n>>> 1/3 复制源码到 WSL 原生盘\n'
rm -rf "$DST"
cp -r "$SRC" "$DST"
echo "  $SRC -> $DST"

cd "$DST" || exit 1

printf '\n>>> 2/3 编译 dbgen\n'
make clean >/dev/null 2>&1

cat > /tmp/ip_cc_wrap.sh <<'WRAP'
#!/bin/sh
exec gcc -std=gnu89 -fcommon -O2 \
  -Wno-implicit-function-declaration -Wno-implicit-int \
  -Wno-error=implicit-function-declaration -Wno-error=implicit-int \
  -Wno-error=int-conversion -Wno-error=incompatible-pointer-types \
  -Wno-error=return-mismatch -Wno-error=declaration-missing-parameter-type \
  "$@"
WRAP
chmod +x /tmp/ip_cc_wrap.sh

if ! make dbgen MACHINE=LINUX DATABASE=ORACLE CC=/tmp/ip_cc_wrap.sh; then
  echo
  echo "[FAIL] 编译失败。请把上面的报错信息贴出来。"
  exit 1
fi

printf '\n>>> 3/3 验证\n'
if [ -x ./dbgen ]; then
  ls -lh ./dbgen
  ./dbgen -h 2>&1 | head -6 || true
  echo
  echo "编译成功：$DST/dbgen"
  echo "下一步：bash /mnt/e/course_file/ip/docs/gen_data.sh"
else
  echo "[FAIL] 未生成 dbgen 可执行文件"
  exit 1
fi
