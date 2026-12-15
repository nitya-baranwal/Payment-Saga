# One Dockerfile for all four services:  docker build --build-arg SERVICE=order-service -t saga/order-service .
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY common/pom.xml common/
COPY order-service/pom.xml order-service/
COPY inventory-service/pom.xml inventory-service/
COPY payment-service/pom.xml payment-service/
COPY bank-simulator/pom.xml bank-simulator/
COPY e2e-tests/pom.xml e2e-tests/
COPY common/src common/src
COPY order-service/src order-service/src
COPY inventory-service/src inventory-service/src
COPY payment-service/src payment-service/src
COPY bank-simulator/src bank-simulator/src
ARG SERVICE
RUN mvn -q -B -DskipTests -pl ${SERVICE} -am package && cp ${SERVICE}/target/${SERVICE}-*-exec.jar /app.jar

# Runtime: JRE only, Alpine, non-root.
FROM eclipse-temurin:21-jre-alpine
RUN addgroup -S -g 10001 app && adduser -S -D -H -u 10001 -G app app
COPY --from=build --chown=10001:10001 /app.jar /app/app.jar
USER 10001
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
