package io.github.m_a_king.redis.streams;

import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.stream.StreamListener;

/**
 * Declares a consumer-group subscription. Registering one as a bean starts reading the stream and taking over entries
 * other consumers abandoned.
 * <p>
 * Entries are not acknowledged automatically. The listener acknowledges an entry once its work is durable, for
 * example with {@code StreamOperations#acknowledgeAndDelete}; an entry that stays unacknowledged is delivered again
 * after {@code redis-streams.reclaim.abandoned-after}. The listener must therefore tolerate the same entry
 * more than once, including concurrently when handling one entry takes longer than that.
 *
 * @param stream the stream key
 * @param group the consumer group, created at startup if absent
 * @param consumer this instance's consumer name, unique per running instance
 * @param listener receives new and taken-over entries
 */
public record RedisStreamSubscription(String stream, String group, String consumer,
		StreamListener<String, MapRecord<String, String, String>> listener) {
}
