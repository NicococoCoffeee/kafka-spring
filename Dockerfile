#run this first: mvn clean package -DskipTests
# 1. 使用 Amazon Corretto 21 作为基础镜像
FROM amazoncorretto:21-alpine

# 2. 设置工作目录
WORKDIR /app

# 3. 将本地 target 目录下打包好的 jar 包拷贝进去
# 注意：请确保你的 jar 包名字和下面一致，或者使用 *.jar
COPY target/*.jar app.jar

# 4. 暴露 8081 端口
EXPOSE 8081

# 5. 启动命令
ENTRYPOINT ["java", "-jar", "app.jar"]