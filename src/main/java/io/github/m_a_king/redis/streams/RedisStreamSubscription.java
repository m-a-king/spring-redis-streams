package io.github.m_a_king.redis.streams;

import org.jspecify.annotations.Nullable;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.stream.StreamListener;
import org.springframework.util.Assert;

/**
 * Declares a consumer-group subscription. Registering one as a bean, in the application context that has the
 * auto-configuration, starts reading the stream and taking over entries other consumers abandoned.
 * <p>
 * An entry is acknowledged when the listener returns normally. When it throws, the entry stays pending and is
 * delivered again after {@code redis-streams.reclaim.abandoned-after}, a wait that grows by
 * {@code redis-streams.reclaim.backoff-multiplier} with every delivery, up to
 * {@code redis-streams.reclaim.max-deliveries} deliveries in total. The listener must tolerate the same entry more
 * than once, for example when the instance stopped right before acknowledging it. It can even arrive concurrently when an
 * instance was paused or cut off from Redis for that long.
 * <p>
 * Other than that, an entry is not taken over while the instance that read it still works on it or on an entry read
 * together with it, however long that takes. A listener that can hang therefore needs a timeout of its own.
 * <p>
 * The listener gets one new entry at a time, but a retried or taken-over entry arrives on another thread and can
 * overlap with it, so it must be thread-safe.
 * <p>
 * Create one with the four-argument constructor and the {@code with...} methods. The canonical constructor grows when
 * a later version adds a setting.
 *
 * @param stream the stream key
 * @param group the consumer group. Every application needs its own: consumers of one group split its entries.
 * Created at startup if absent, and then reads the stream from its beginning
 * @param consumer this instance's consumer name, unique per running instance
 * @param listener receives new and taken-over entries
 * @param acknowledgeMode what happens to an entry the listener handled
 * @param exhaustedHandler receives entries that used up their deliveries; when {@code null} they are logged and
 * acknowledged
 */
public record RedisStreamSubscription(String stream, String group, String consumer,
		StreamListener<String, MapRecord<String, String, String>> listener, AcknowledgeMode acknowledgeMode,
		@Nullable ExhaustedEntryHandler exhaustedHandler) {

	public RedisStreamSubscription {
		Assert.hasText(stream, "A subscription needs a stream");
		Assert.hasText(group, "A subscription needs a consumer group");
		Assert.hasText(consumer, "A subscription needs a consumer name");
		Assert.notNull(listener, "A subscription needs a listener");
		Assert.notNull(acknowledgeMode, "A subscription needs an acknowledge mode");
	}

	/**
	 * Creates a subscription that acknowledges handled entries and leaves them in the stream.
	 */
	public RedisStreamSubscription(String stream, String group, String consumer,
			StreamListener<String, MapRecord<String, String, String>> listener) {
		this(stream, group, consumer, listener, AcknowledgeMode.ACKNOWLEDGE, null);
	}

	public RedisStreamSubscription withAcknowledgeMode(AcknowledgeMode acknowledgeMode) {
		return new RedisStreamSubscription(stream, group, consumer, listener, acknowledgeMode, exhaustedHandler);
	}

	public RedisStreamSubscription withExhaustedHandler(ExhaustedEntryHandler exhaustedHandler) {
		return new RedisStreamSubscription(stream, group, consumer, listener, acknowledgeMode, exhaustedHandler);
	}
}
