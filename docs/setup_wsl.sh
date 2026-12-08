#!/usr/bin/env bash
# ============================================================
# MSBD6910 独立项目 —— WSL / Ubuntu 依赖安装
# 用法（在 Ubuntu 终端中）：
#   bash /mnt/e/course_file/ip/docs/setup_wsl.sh
#
# 安装内容：JDK（优先 17，回退 21）、build-essential、unzip
# 并写入 JAVA_HOME 到 ~/.bashrc
# 需要 sudo 密码（执行时会提示输入）
# ============================================================
set -u

say(){ printf '\n>>> %s\n' "$*"; }

say "1/5 网络连通性检查"
TEST_URL=$(grep -rhoE 'https?://[^ ]+' /etc/apt/sources.list.d/*.sources 2>/dev/null | head -1)
[ -z "$TEST_URL" ] && TEST_URL=$(grep -hoE 'https?://[^ ]+' /etc/apt/sources.list 2>/dev/null | head -1)
if [ -n "$TEST_URL" ] && curl -fsI --max-time 10 "$TEST_URL" >/dev/null 2>&1; then
  echo "  [OK] 当前 apt 源可达：$TEST_URL"
else
  echo "  [WARN] 当前 apt 源不可达：${TEST_URL:-未识别}"
  echo "         若 apt update 卡住，请先执行换源脚本："
  echo "           bash /mnt/e/course_file/ip/docs/fix_apt_mirror.sh"
fi

say "2/5 刷新软件索引"
if ! sudo apt update; then
  echo "  [FAIL] apt update 失败，请先解决网络或软件源问题，再重新运行本脚本。"
  exit 1
fi

say "3/5 选择 JDK 版本"
if apt-cache show openjdk-17-jdk >/dev/null 2>&1; then
  JDK=openjdk-17-jdk
  echo "  使用 openjdk-17-jdk（Flink 1.18 推荐）"
elif apt-cache show openjdk-21-jdk >/dev/null 2>&1; then
  JDK=openjdk-21-jdk
  echo "  [注意] 源中无 openjdk-17，改用 openjdk-21（Flink 1.18 对 21 为实验性支持）"
else
  echo "  [FAIL] 未找到可用 JDK，请手动执行：apt-cache search openjdk"
  exit 1
fi

say "4/5 安装依赖"
sudo apt install -y "$JDK" build-essential unzip || {
  echo "  [FAIL] 安装失败，请检查上面的报错信息。"
  exit 1
}

say "5/5 配置 JAVA_HOME"
JBIN=$(readlink -f "$(command -v java)")
JH=$(dirname "$(dirname "$JBIN")")
if grep -q '^export JAVA_HOME=' "$HOME/.bashrc" 2>/dev/null; then
  sed -i "s|^export JAVA_HOME=.*|export JAVA_HOME=$JH|" "$HOME/.bashrc"
  echo "  已更新 ~/.bashrc 中的 JAVA_HOME"
else
  printf '\nexport JAVA_HOME=%s\nexport PATH=$JAVA_HOME/bin:$PATH\n' "$JH" >> "$HOME/.bashrc"
  echo "  已向 ~/.bashrc 追加 JAVA_HOME"
fi
export JAVA_HOME="$JH"
export PATH="$JAVA_HOME/bin:$PATH"

say "验证结果"
echo "-- java --";  java -version 2>&1 | head -2
echo "-- javac --"; javac -version 2>&1
echo "-- gcc --";   gcc --version 2>&1 | head -1
echo "-- make --";  make --version 2>&1 | head -1
echo "-- unzip --"; unzip -v 2>&1 | head -1
echo "JAVA_HOME=$JAVA_HOME"
echo
echo "完成。请执行 source ~/.bashrc 或重开终端使 JAVA_HOME 生效。"
echo "然后重跑自检：bash /mnt/e/course_file/ip/docs/check_env_wsl.sh"
