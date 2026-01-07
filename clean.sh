#!/bin/bash
# 1. 强杀所有 Java 进程（防止文件占用）
echo "Killing Java processes..."
powershell.exe -Command "Stop-Process -Name java -Force" 2>/dev/null

# 2. 清理那个该死的 tmp 目录
echo "Cleaning logs..."
rm -rf /c/tmp/kraft-combined-logs

# 3. 重新格式化（KRaft 模式）
echo "Re-formatting storage..."
K_HOME="/c/tools/technical/kafka_2.13-4.1.1"
UUID=$($K_HOME/bin/kafka-storage.sh random-uuid)
#$K_HOME/bin/kafka-storage.sh format -t $UUID -c $K_HOME/config/kraft/server.properties
$K_HOME/bin/kafka-storage.sh format --standalone -t $UUID -c config/server.properties

echo "Done! 现在你可以运行你的 kafka-go 了。"