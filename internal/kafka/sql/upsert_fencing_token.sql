INSERT INTO kafka_consumer_inbox (consumer_group, topic, partition, last_processed_offset, fencing_token)
VALUES ($1, $2, $3, -1, 1)
ON CONFLICT (consumer_group, topic, partition)
DO UPDATE SET fencing_token = kafka_consumer_inbox.fencing_token + 1
RETURNING fencing_token, last_processed_offset