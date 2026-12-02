package io.github.m_a_king.redis.streams;

import org.springframework.data.redis.connection.RedisStreamCommands.StreamDeletionPolicy;
import org.springframework.data.redis.connection.RedisStreamCommands.XDelOptions;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Hands an entry to its listener and acknowledges it, the same way for new and taken-over entries.
 */
class RedisStreamEntryHandler {

	private static final XDelOptions ONCE_ACKNOWLEDGED_BY_ALL_GROUPS = XDelOptions
			.deletionPolicy(StreamDeletionPolicy.removeAcknowledged());

	private final StringRedisTemplate redis;

	RedisStreamEntryHandler(StringRedisTemplate redis) {
		this.redis = redis;
	}

	// Without this an older Redis would only reject the command after the listener ran, again and again for the same
	// entry. The id never exists, so nothing is deleted.
	void verifySupported(RedisStreamSubscription subscription) {
		if (subscription.acknowledgeMode() == AcknowledgeMode.ACKNOWLEDGE_AND_DELETE) {
			redis.opsForStream().acknowledgeAndDelete(subscription.stream(), subscription.group(),
					ONCE_ACKNOWLEDGED_BY_ALL_GROUPS, "0-0");
		}
	}

	void handle(RedisStreamSubscription subscription, MapRecord<String, String, String> entry) {
		call(() -> subscription.listener().onMessage(entry));
		try {
			acknowledge(subscription, entry);
		}
		catch (RuntimeException e) {
			throw new IllegalStateException("Entry " + entry.getId() + " of stream " + subscription.stream()
					+ " was handled but not acknowledged and will be delivered again", e);
		}
	}

	private void acknowledge(RedisStreamSubscription subscription, MapRecord<String, String, String> entry) {
		switch (subscription.acknowledgeMode()) {
			case ACKNOWLEDGE -> redis.opsForStream().acknowledge(subscription.group(), entry);
			case ACKNOWLEDGE_AND_DELETE -> redis.opsForStream()
					.acknowledgeAndDelete(subscription.group(), entry, ONCE_ACKNOWLEDGED_BY_ALL_GROUPS);
			case MANUAL -> {
			}
		}
	}

	// Anything but a RuntimeException ends the read loop of the container for good: an Error, or a checked exception
	// a Kotlin listener throws without declaring it.
	private static void call(Runnable listener) {
		try {
			listener.run();
		}
		catch (RuntimeException e) {
			throw e;
		}
		catch (Throwable e) {
			throw new IllegalStateException("Listener failed", e);
		}
	}
}
