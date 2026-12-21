# syntax=docker/dockerfile:1

FROM eclipse-temurin:21-jdk AS build
WORKDIR /workspace
COPY .mvn/ .mvn/
COPY mvnw pom.xml ./
RUN ./mvnw -B -ntp dependency:go-offline
COPY src/ src/
RUN ./mvnw -B -ntp -DskipTests package && cp target/datasync-engine-*.jar app.jar

FROM eclipse-temurin:21-jre
RUN groupadd --system datasync && useradd --system --gid datasync --no-create-home datasync
WORKDIR /app
COPY --from=build /workspace/app.jar app.jar
USER datasync
EXPOSE 8080
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
