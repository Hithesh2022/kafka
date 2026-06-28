FROM eclipse-temurin:17-jdk-alpine AS builder
WORKDIR /app
RUN apk add --no-cache maven
COPY pom.xml .
COPY common/pom.xml common/pom.xml
COPY common/src common/src
COPY dlq-service/pom.xml dlq-service/pom.xml
COPY dlq-service/src dlq-service/src
RUN mvn -pl common,dlq-service -am clean package -DskipTests

FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
COPY --from=builder /app/dlq-service/target/dlq-service-*.jar app.jar
EXPOSE 8085 9095
ENTRYPOINT ["java", "-jar", "app.jar"]
