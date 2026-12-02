package io.github.m_a_king.redis.streams;

import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.stream.StreamListener;

/**
 * Declares a consumer-group subscription. Registering one as a bean starts reading the stream and taking over entries
 * other consumers abandoned.
 * <p>
 * An entry is acknowledged when the listener returns normally. When it throws, the entry stays pending and is
 * delivered again after {@code redis-streams.reclaim.abandoned-after}. The listener must tolerate the same entry more
 * than once, including concurrently: the time counts from the moment the entry was read, so it includes waiting for the
 * entries read together with it.
 *
 * @param stream the stream key
 * @param group the consumer group, created at startup if absent
 * @param consumer this instance's consumer name, unique per running instance
 * @param listener receives new and taken-over entries
 * @param acknowledgeMode what happens to an entry the listener handled
 */
public record RedisStreamSubscription(String stream, String group, String consumer,
		StreamListener<String, MapRecord<String, String, String>> listener, AcknowledgeMode acknowledgeMode) {

	/**
	 * Creates a subscription that acknowledges handled entries and leaves them in the stream.
	 */
	public RedisStreamSubscription(String stream, String group, String consumer,
			StreamListener<String, MapRecord<String, String, String>> listener) {
		this(stream, group, consumer, listener, AcknowledgeMode.ACKNOWLEDGE);
	}

	public RedisStreamSubscription withAcknowledgeMode(AcknowledgeMode acknowledgeMode) {
		return new RedisStreamSubscription(stream, group, consumer, listener, acknowledgeMode);
	}
}
