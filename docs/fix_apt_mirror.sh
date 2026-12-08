#!/usr/bin/env bash
# ============================================================
# 修复 apt 源：archive.ubuntu.com 不可达时切换到国内镜像
# 用法（在 Ubuntu 终端中）：
#   bash /mnt/e/course_file/ip/docs/fix_apt_mirror.sh
#
# 作用：
#   1) 按优先级测试国内镜像可达性
#   2) 备份原 apt 源并改写为可用镜像
#   3) 刷新索引
#   4) 自动调用 setup_wsl.sh 安装 JDK / build-essential / unzip
# 需要 sudo 密码
# ============================================================
set -u

say(){ printf '\n>>> %s\n' "$*"; }

SUDO=""
if [ "$(id -u)" -ne 0 ]; then SUDO="sudo"; fi

. /etc/os-release
CODENAME="${VERSION_CODENAME:-}"
if [ -z "$CODENAME" ]; then
  echo "无法识别发行版代号（/etc/os-release 缺少 VERSION_CODENAME）"
  exit 1
fi
printf '系统: %s (codename=%s)\n' "${PRETTY_NAME:-unknown}" "$CODENAME"

say "1/4 测试镜像可达性"
MIRROR=""
for m in \
  "https://mirrors.aliyun.com/ubuntu" \
  "https://mirrors.tuna.tsinghua.edu.cn/ubuntu" \
  "https://mirrors.ustc.edu.cn/ubuntu" \
  "https://repo.huaweicloud.com/ubuntu" ; do
  printf '  %-45s' "$m"
  if curl -fsI --max-time 8 "$m/dists/$CODENAME/Release" >/dev/null 2>&1; then
    echo "可达"
    MIRROR="$m"
    break
  fi
  echo "不可达"
done

if [ -z "$MIRROR" ]; then
  echo
  echo "  [FAIL] 所有镜像均不可达。请依次排查："
  echo "    1) Windows 系统代理是否开启（127.0.0.1 代理无法被 NAT 模式 WSL 访问）"
  echo "    2) 是否需要为 apt 单独配置代理："
  echo "       sudo tee /etc/apt/apt.conf.d/99proxy >/dev/null <<EOF"
  echo "       Acquire::http::Proxy \"http://<Windows主机IP>:<端口>\";"
  echo "       Acquire::https::Proxy \"http://<Windows主机IP>:<端口>\";"
  echo "       EOF"
  echo "    3) 或临时关闭 Windows 代理后重试"
  exit 1
fi
printf '  选用: %s\n' "$MIRROR"

say "2/4 备份并改写 apt 源"
STAMP=$(date +%Y%m%d%H%M%S)
CHANGED=0

F=/etc/apt/sources.list.d/ubuntu.sources
if [ -f "$F" ]; then
  $SUDO cp -a "$F" "$F.bak.$STAMP"
  $SUDO sed -i -E "s#^URIs:.*#URIs: ${MIRROR}/#" "$F"
  CHANGED=1
  echo "  已改写 $F"
  echo "  备份: $F.bak.$STAMP"
fi

F=/etc/apt/sources.list
if [ -f "$F" ] && grep -qE '^[[:space:]]*deb[[:space:]]' "$F"; then
  $SUDO cp -a "$F" "$F.bak.$STAMP"
  $SUDO sed -i -E "s#https?://[^ ]*/ubuntu#${MIRROR}#g" "$F"
  CHANGED=1
  echo "  已改写 $F"
  echo "  备份: $F.bak.$STAMP"
fi

if [ "$CHANGED" -eq 0 ]; then
  echo "  [FAIL] 未找到 apt 源文件，请手动检查 /etc/apt/sources.list.d/"
  exit 1
fi

say "3/4 刷新索引（带超时，避免再次长时间卡住）"
if ! $SUDO apt update -o Acquire::http::Timeout=20 -o Acquire::https::Timeout=20 -o Acquire::Retries=1; then
  echo "  [FAIL] apt update 仍失败。"
  echo "  可用以下命令回滚本次改动："
  echo "    sudo cp $F.bak.$STAMP $F"
  exit 1
fi

say "4/4 安装依赖并配置 JAVA_HOME"
SELF_DIR=$(dirname "$(readlink -f "$0")")
bash "$SELF_DIR/setup_wsl.sh"
