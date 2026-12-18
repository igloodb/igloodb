FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY pom.xml .
COPY src ./src
RUN mvn -B -DskipTests package
FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /src/target/jdbc-sidecar-*.jar /app/sidecar.jar
COPY --from=build /src/target/dependency /app/lib
RUN mkdir /app/drivers
EXPOSE 32010
ENTRYPOINT ["java", "--add-opens=java.base/java.nio=ALL-UNNAMED", "-cp", "/app/sidecar.jar:/app/lib/*:/app/drivers/*", "dev.igloodb.bridge.Main"]
