# Multi-stage build for all runnable modules. Pick one with --target:
#   docker build --target gateway -t relaygate/gateway .
#   docker build --target mock-upstream -t relaygate/mock-upstream .
#   docker build --target loadgen -t relaygate/loadgen .
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY gateway/pom.xml gateway/
COPY mock-upstream/pom.xml mock-upstream/
COPY loadgen/pom.xml loadgen/
RUN mvn -B -q dependency:go-offline -DskipTests || true
COPY . .
RUN mvn -B -q -DskipTests package

FROM eclipse-temurin:21-jre AS gateway
WORKDIR /app
COPY --from=build /src/gateway/target/relaygate-gateway.jar app.jar
ENV JAVA_OPTS="-XX:MaxRAMPercentage=75 -XX:+UseG1GC"
EXPOSE 8080
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar app.jar"]

FROM eclipse-temurin:21-jre AS mock-upstream
WORKDIR /app
COPY --from=build /src/mock-upstream/target/relaygate-mock-upstream.jar app.jar
ENV JAVA_OPTS="-XX:MaxRAMPercentage=75"
EXPOSE 9001
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar app.jar"]

FROM eclipse-temurin:21-jre AS loadgen
WORKDIR /app
COPY --from=build /src/loadgen/target/relaygate-loadgen.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
