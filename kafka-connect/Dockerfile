FROM confluentinc/cp-kafka-connect:7.6.0

RUN confluent-hub install --no-prompt debezium/debezium-connector-postgresql:2.4.2
RUN confluent-hub install --no-prompt confluentinc/kafka-connect-s3:latest
