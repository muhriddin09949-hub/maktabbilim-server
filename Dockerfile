FROM gradle:8.10.2-jdk17 AS build
WORKDIR /app
COPY . .
RUN gradle shadowJar --no-daemon
FROM eclipse-temurin:17-jre-jammy
RUN apt-get update && apt-get install -y --no-install-recommends python3 python3-pip && \
    pip3 install --no-cache-dir --upgrade edge-tts && \
    rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /app/build/libs/maktabbilim-server-all.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-Xms128m", "-Xmx384m", "-jar", "app.jar"]
