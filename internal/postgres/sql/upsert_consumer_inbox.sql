INSERT INTO kafka_consumer_inbox (
	consumer_group, topic, partition, last_processed_offset, fencing_token, updated_at
) VALUES ($1, $2, $3, $4, $5, NOW())
ON CONFLICT (consumer_group, topic, partition)
DO UPDATE SET
	last_processed_offset = GREATEST(kafka_consumer_inbox.last_processed_offset, EXCLUDED.last_processed_offset),
	fencing_token = EXCLUDED.fencing_token,
	updated_at = NOW()
WHERE EXCLUDED.fencing_token >= kafka_consumer_inbox.fencing_token