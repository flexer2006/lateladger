INSERT INTO kafka_consumer_inbox (consumer_group, topic, partition, last_processed_offset, fencing_token)
VALUES ('grp-synth-default', $1, $2, $3, 1)
ON CONFLICT (consumer_group, topic, partition) DO UPDATE
SET last_processed_offset = $3, updated_at = NOW();
