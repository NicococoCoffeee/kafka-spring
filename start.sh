#!/bin/bash
# ~/start-kafka-admin.sh
echo "正在启动 Kafka（需要管理员权限）..."
powershell.exe -Command "Start-Process -FilePath 'C:\Program Files\Git\git-bash.exe' -ArgumentList '-c \"cd /c/tools/technical/kafka_2.13-4.1.1 && ./bin/kafka-server-start.sh config/server.properties\"' -Verb RunAs"