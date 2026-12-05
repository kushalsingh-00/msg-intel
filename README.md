# Compliance Message Intelligence

Personal project using made-up data.

## Step 1: REST API -> Kafka
Needs Java 17+, Maven, Docker.

    docker compose up -d
    mvn spring-boot:run

    curl -i -X POST localhost:8080/api/messages -H "Content-Type: application/json" \
      -d '{"sender":"alice","recipient":"bob","body":"Guaranteed returns, keep this quiet"}'

Read the topic:

    docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
      --bootstrap-server localhost:9092 --topic messages.inbound --from-beginning

Tests (no Docker needed): mvn test

## Step 2: consumer, PostgreSQL, retries, dead-letter topic

    docker compose up -d
    mvn spring-boot:run

POST a message, then: curl localhost:8080/api/messages/<id>
Failed records go to the topic messages.inbound.dlt.

## Step 3: embeddings and semantic search

    ollama pull nomic-embed-text
    docker compose up -d
    mvn spring-boot:run
    curl "localhost:8080/api/search?q=promising%20fixed%20profits"

Only messages consumed from this step onwards are searchable.
