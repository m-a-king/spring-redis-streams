package io.github.m_a_king.redis.streams;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.RedisStreamCommands.StreamDeletionPolicy;
import org.springframework.data.redis.connection.RedisStreamCommands.XDelOptions;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Hands an entry to its listener and acknowledges it, the same way for new and taken-over entries.
 */
class RedisStreamEntryHandler {

	private static final Logger log = LoggerFactory.getLogger(RedisStreamEntryHandler.class);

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

	// Acknowledged but not deleted, whatever the mode: the stream may hold the only copy, and a handler that wants the
	// entry gone can delete it.
	void giveUp(RedisStreamSubscription subscription, MapRecord<String, String, String> entry, long deliveries) {
		var handler = subscription.exhaustedHandler();
		if (handler == null) {
			log.error("Giving up on entry {} of stream {} for group {} after {} deliveries", entry.getId(),
					subscription.stream(), subscription.group(), deliveries);
		}
		else {
			call(() -> handler.handle(new ExhaustedEntry(entry, subscription.group(), deliveries)));
		}
		redis.opsForStream().acknowledge(subscription.group(), entry);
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

	// An Error must not end the loop calling this, and a Kotlin listener can throw a checked exception without declaring
	// it.
	private static void call(Runnable code) {
		try {
			code.run();
		}
		catch (RuntimeException e) {
			throw e;
		}
		catch (Throwable e) {
			throw new IllegalStateException("Listener failed", e);
		}
		finally {
			// A listener may leave the thread interrupted. Every Redis command after it would fail, the acknowledgement
			// first. Stopping does not rely on the flag.
			Thread.interrupted();
		}
	}
}
