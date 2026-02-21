FROM maven:3.9.6-eclipse-temurin-11 AS builder
WORKDIR /app
COPY pom.xml ./
COPY src ./src
RUN mvn -q -DskipTests package

FROM apache/flink:1.18.1-scala_2.12-java11

# Copy job jar
COPY --from=builder /app/target/streaming-job.jar /opt/flink/usrlib/streaming-job.jar

# Wait-for-kafka wrapper around the original Flink entrypoint
COPY entrypoint.sh /opt/entrypoint.sh
RUN chmod +x /opt/entrypoint.sh

ENTRYPOINT ["/opt/entrypoint.sh"]
