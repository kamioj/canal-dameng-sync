# syntax=docker/dockerfile:1.7

ARG BASE_IMAGE=eclipse-temurin:17-jre
FROM ${BASE_IMAGE}
ARG APP_JAR=canal-dameng-sync-1.0.0.jar
ENV JAVA_OPTS=""
WORKDIR /app
VOLUME ["/app/checkpoint"]
COPY ${APP_JAR} app.jar
EXPOSE 8080
ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar /app/app.jar"]

