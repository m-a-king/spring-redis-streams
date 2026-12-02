package io.github.m_a_king.redis.streams;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.Executors;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.data.redis.RedisSystemException;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.stream.StreamMessageListenerContainer;
import org.springframework.data.redis.stream.StreamMessageListenerContainer.StreamMessageListenerContainerOptions;
import org.springframework.data.redis.stream.StreamMessageListenerContainer.StreamReadRequest;

import io.github.m_a_king.redis.streams.RedisStreamsProperties.ConsumerSettings;

/**
 * Reads every {@link RedisStreamSubscription}.
 * <p>
 * Spring Data Redis' container stops reading on the first error and acknowledges entries on delivery by default;
 * both are switched off here. Stopping happens in the lifecycle phase so entries being handled can finish before the
 * connection factory closes its connections.
 */
public class RedisStreamConsumers implements SmartLifecycle {

	private static final Logger log = LoggerFactory.getLogger(RedisStreamConsumers.class);

	private final RedisConnectionFactory connectionFactory;
	private final StringRedisTemplate redis;
	private final List<RedisStreamSubscription> subscriptions;
	private final ConsumerSettings consumer;

	private volatile @Nullable Running running;

	// Executors cannot be reopened once closed, so every start builds its own set.
	private record Running(StreamMessageListenerContainer<String, MapRecord<String, String, String>> container,
			SimpleAsyncTaskExecutor readers) {
	}

	public RedisStreamConsumers(RedisConnectionFactory connectionFactory, StringRedisTemplate redis,
			List<RedisStreamSubscription> subscriptions, RedisStreamsProperties properties) {
		this.connectionFactory = connectionFactory;
		this.redis = redis;
		this.subscriptions = List.copyOf(subscriptions);
		this.consumer = properties.consumer();
	}

	@Override
	public synchronized void start() {
		if (running != null) {
			return;
		}
		var readers = new SimpleAsyncTaskExecutor("redis-stream-consumer-");
		readers.setTaskTerminationTimeout(consumer.stopTimeout().toMillis());
		var container = StreamMessageListenerContainer.create(connectionFactory,
				StreamMessageListenerContainerOptions.builder()
						.pollTimeout(consumer.pollTimeout())
						.batchSize(consumer.batchSize())
						.executor(readers)
						.build());
		subscriptions.forEach(subscription -> register(container, subscription));
		container.start();
		running = new Running(container, readers);
	}

	@Override
	public synchronized void stop() {
		var current = running;
		if (current == null) {
			return;
		}
		running = null;
		current.container().stop();
		current.readers().close();
	}

	@Override
	public boolean isRunning() {
		return running != null;
	}

	private void register(StreamMessageListenerContainer<String, MapRecord<String, String, String>> container,
			RedisStreamSubscription subscription) {
		createGroupIfAbsent(subscription);
		container.register(StreamReadRequest.builder(StreamOffset.create(subscription.stream(), ReadOffset.lastConsumed()))
				.consumer(Consumer.from(subscription.group(), subscription.consumer()))
				.autoAcknowledge(false)
				.cancelOnError(e -> false)
				.errorHandler(e -> recover(subscription, e))
				.build(), subscription.listener());
	}

	// The read loop retries at once, so an error that repeats immediately (the stream and its group deleted, a wrong
	// key type, a missing permission) would spin without the pause. Recreating the group is what clears the first.
	private void recover(RedisStreamSubscription subscription, Throwable cause) {
		log.error("Could not read or handle stream {}; unacknowledged entries stay pending",
				subscription.stream(), cause);
		try {
			createGroupIfAbsent(subscription);
		}
		catch (RuntimeException e) {
			log.warn("Could not recreate group {} of stream {}: {}", subscription.group(), subscription.stream(),
					e.getMessage());
		}
		finally {
			pause(consumer.retryDelay());
		}
	}

	private void createGroupIfAbsent(RedisStreamSubscription subscription) {
		try {
			redis.opsForStream().createGroup(subscription.stream(), ReadOffset.from("0"), subscription.group());
		}
		catch (RedisSystemException e) {
			if (!isBusyGroup(e)) {
				throw e;
			}
		}
	}

	private static boolean isBusyGroup(RedisSystemException e) {
		var message = e.getMostSpecificCause().getMessage();
		return message != null && message.startsWith("BUSYGROUP");
	}

	private static void pause(Duration delay) {
		try {
			Thread.sleep(delay.toMillis());
		}
		catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}
}
