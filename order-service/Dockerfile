# Build stage: the reactor builds the shared contracts module together with this service.
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml .
COPY contracts/pom.xml contracts/pom.xml
COPY order-service/pom.xml order-service/pom.xml
COPY fulfilment-service/pom.xml fulfilment-service/pom.xml
COPY e2e/pom.xml e2e/pom.xml
COPY contracts/src contracts/src
COPY order-service/src order-service/src
RUN mvn -B -ntp -pl order-service -am -DskipTests package

FROM eclipse-temurin:21-jre-alpine
RUN addgroup -S masar && adduser -S -G masar masar
WORKDIR /app
COPY --from=build /build/order-service/target/*-exec.jar /app/app.jar
USER masar
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=3s --start-period=40s --retries=5 \
    CMD wget -qO- http://localhost:8080/actuator/health/liveness || exit 1
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-XX:+ExitOnOutOfMemoryError", "-jar", "/app/app.jar"]
