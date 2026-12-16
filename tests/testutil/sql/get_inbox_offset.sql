SELECT last_processed_offset
FROM kafka_consumer_inbox
WHERE topic = $1 AND partition = $2
LIMIT 1;
