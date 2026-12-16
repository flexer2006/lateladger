SELECT fencing_token, last_processed_offset
FROM kafka_consumer_inbox
WHERE consumer_group = $1 AND topic = $2 AND partition = $3
FOR UPDATE