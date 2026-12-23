FROM debezium/connect-base:2.6

COPY jar/*jar /kafka/connect/batch-sink-connector/
