package io.github.m_a_king.redis.streams;

import org.springframework.data.redis.connection.stream.MapRecord;

/**
 * Hands an entry to its listener, the same way for new and taken-over entries.
 */
class RedisStreamEntryHandler {

	void handle(RedisStreamSubscription subscription, MapRecord<String, String, String> entry) {
		call(() -> subscription.listener().onMessage(entry));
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
