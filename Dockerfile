FROM eclipse-temurin:25-jdk AS build
WORKDIR /src
COPY . .
RUN ./gradlew --no-daemon bootJar

FROM eclipse-temurin:25-jre
ARG SERVICE
WORKDIR /app
COPY --from=build /src/${SERVICE}/build/libs/${SERVICE}.jar app.jar
USER 1000
ENTRYPOINT ["java", "-jar", "app.jar"]
