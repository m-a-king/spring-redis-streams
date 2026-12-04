package io.github.m_a_king.redis.streams;

import java.time.Duration;
import java.util.List;
import java.util.function.BooleanSupplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.core.StringRedisTemplate;

import io.github.m_a_king.redis.streams.RedisStreamsProperties.ConsumerSettings;

/**
 * Reads the new entries of one subscription, a batch at a time.
 * <p>
 * Not built on Spring Data's {@code StreamMessageListenerContainer}: it hands out entries one by one, which hides what
 * was read but not handled yet.
 */
class RedisStreamReader {

	private static final Logger log = LoggerFactory.getLogger(RedisStreamReader.class);

	private final StringRedisTemplate redis;
	private final RedisStreamEntryHandler entryHandler;
	private final ConsumerSettings settings;

	RedisStreamReader(StringRedisTemplate redis, RedisStreamEntryHandler entryHandler, ConsumerSettings settings) {
		this.redis = redis;
		this.entryHandler = entryHandler;
		this.settings = settings;
	}

	void createGroupIfAbsent(RedisStreamSubscription subscription) {
		try {
			redis.opsForStream().createGroup(subscription.stream(), ReadOffset.from("0"), subscription.group());
		}
		catch (RuntimeException e) {
			if (!isBusyGroup(e)) {
				throw e;
			}
		}
	}

	/**
	 * @param stopped no further batch is read once this is true
	 * @param cancelled the rest of the current batch is dropped once this is true; it stays pending
	 */
	void read(ActiveSubscription active, BooleanSupplier stopped, BooleanSupplier cancelled) {
		while (!stopped.getAsBoolean()) {
			try {
				handle(active, nextBatch(active.subscription()), cancelled);
			}
			// Also an Error: this loop is all that reads the stream.
			catch (Throwable e) {
				if (!stopped.getAsBoolean()) {
					recover(active.subscription(), e);
				}
			}
		}
	}

	private void handle(ActiveSubscription active, List<MapRecord<String, String, String>> batch, BooleanSupplier cancelled) {
		var ids = batch.stream().map(MapRecord::getId).toList();
		active.begin(ids);
		try {
			for (var entry : batch) {
				if (cancelled.getAsBoolean()) {
					return;
				}
				if (active.isUnfinished(entry.getId())) {
					handle(active, entry);
				}
			}
		}
		finally {
			active.finish(ids);
		}
	}

	private List<MapRecord<String, String, String>> nextBatch(RedisStreamSubscription subscription) {
		var options = StreamReadOptions.empty().count(settings.batchSize()).block(settings.pollTimeout());
		var entries = redis.<String, String> opsForStream()
				.read(Consumer.from(subscription.group(), subscription.consumer()), options,
						StreamOffset.create(subscription.stream(), ReadOffset.lastConsumed()));
		return entries == null ? List.of() : entries;
	}

	private void handle(ActiveSubscription active, MapRecord<String, String, String> entry) {
		var failed = false;
		try {
			entryHandler.handle(active.subscription(), entry);
		}
		catch (Throwable e) {
			failed = true;
			log.error("Could not handle entry {} of stream {}; it stays pending and is delivered again", entry.getId(),
					entry.getStream(), e);
		}
		finally {
			active.finish(List.of(entry.getId()));
		}
		if (failed) {
			pause(settings.retryDelay());
		}
	}

	// An error that repeats immediately (the stream and its group deleted, a wrong key type, a missing permission) would
	// spin without the pause. Recreating the group is what clears the first.
	private void recover(RedisStreamSubscription subscription, Throwable cause) {
		log.error("Could not read stream {}", subscription.stream(), cause);
		try {
			createGroupIfAbsent(subscription);
		}
		catch (Throwable e) {
			log.warn("Could not recreate group {} of stream {}: {}", subscription.group(), subscription.stream(),
					e.getMessage());
		}
		finally {
			pause(settings.retryDelay());
		}
	}

	// By message, because the drivers are translated to different exceptions.
	private static boolean isBusyGroup(RuntimeException e) {
		var message = NestedExceptionUtils.getMostSpecificCause(e).getMessage();
		return message != null && message.startsWith("BUSYGROUP");
	}

	// Only stopping interrupts this thread, and the loop asks for that itself. Restoring the flag would fail every
	// following command.
	private static void pause(Duration delay) {
		try {
			Thread.sleep(delay.toMillis());
		}
		catch (InterruptedException e) {
			log.debug("Interrupted while waiting to read again");
		}
	}
}
