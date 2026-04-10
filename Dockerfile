# Stage 1: Build
FROM maven:3.8.5-openjdk-17 AS build
COPY src /home/app/src
COPY pom.xml /home/app
RUN mvn -f /home/app/pom.xml clean package

# Stage 2: Runtime
FROM eclipse-temurin:17-jdk
COPY --from=build /home/app/target/bulkdataprocessing-1.0-SNAPSHOT.jar app.jar
ENTRYPOINT ["java", "-jar", "/app.jar"]