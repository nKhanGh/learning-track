FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY target/enrollment-service-*.jar /app/app.jar
USER 10001
ENTRYPOINT ["java","-XX:MaxRAMPercentage=65","-jar","app.jar"]
