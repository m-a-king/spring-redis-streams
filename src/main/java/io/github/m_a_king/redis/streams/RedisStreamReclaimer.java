package io.github.m_a_king.redis.streams;

import java.time.Duration;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.PendingMessage;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Takes over pending entries whose consumer stopped acknowledging them and hands them to the subscription's listener.
 */
class RedisStreamReclaimer {

	private static final Logger log = LoggerFactory.getLogger(RedisStreamReclaimer.class);

	private final StringRedisTemplate redis;
	private final RedisStreamEntryHandler entryHandler;
	private final long batchSize;

	RedisStreamReclaimer(StringRedisTemplate redis, RedisStreamEntryHandler entryHandler, long batchSize) {
		this.redis = redis;
		this.entryHandler = entryHandler;
		this.batchSize = batchSize;
	}

	void reclaim(RedisStreamSubscription subscription, Duration abandonedAfter) {
		var ids = redis.opsForStream()
				.pending(subscription.stream(), subscription.group(), Range.unbounded(), batchSize, abandonedAfter)
				.stream()
				.map(PendingMessage::getId)
				.toArray(RecordId[]::new);
		if (ids.length == 0) {
			return;
		}
		List<MapRecord<String, String, String>> taken = redis.<String, String> opsForStream()
				.claim(subscription.stream(), subscription.group(), subscription.consumer(), abandonedAfter, ids);
		taken.forEach(entry -> handle(subscription, entry));
	}

	// One failing entry must not keep the rest of the batch from being handled; it stays pending for the next scan.
	private void handle(RedisStreamSubscription subscription, MapRecord<String, String, String> entry) {
		try {
			entryHandler.handle(subscription, entry);
		}
		catch (Exception e) {
			log.warn("Could not handle taken-over entry {} of stream {}", entry.getId(), subscription.stream(), e);
		}
	}
}
