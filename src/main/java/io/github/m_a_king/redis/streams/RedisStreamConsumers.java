package io.github.m_a_king.redis.streams;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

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
import org.springframework.scheduling.concurrent.CustomizableThreadFactory;

import io.github.m_a_king.redis.streams.RedisStreamsProperties.ConsumerSettings;
import io.github.m_a_king.redis.streams.RedisStreamsProperties.ReclaimSettings;

/**
 * Reads every {@link RedisStreamSubscription} and periodically takes over its abandoned entries.
 * <p>
 * Spring Data Redis' container stops reading on the first error and acknowledges entries on delivery by default;
 * both are switched off here, and an entry is acknowledged only after its listener returned. Stopping happens in the lifecycle phase so entries being handled can finish before the
 * connection factory closes its connections.
 */
public class RedisStreamConsumers implements SmartLifecycle {

	private static final Logger log = LoggerFactory.getLogger(RedisStreamConsumers.class);

	private final RedisConnectionFactory connectionFactory;
	private final StringRedisTemplate redis;
	private final Supplier<List<RedisStreamSubscription>> subscriptions;
	private final ConsumerSettings consumer;
	private final ReclaimSettings reclaim;
	private final RedisStreamEntryHandler entryHandler;
	private final RedisStreamReclaimer reclaimer;
	private final Set<RedisStreamSubscription> reclaiming = ConcurrentHashMap.newKeySet();

	private volatile @Nullable Running running;

	// Executors cannot be reopened once closed, so every start builds its own set.
	private record Running(StreamMessageListenerContainer<String, MapRecord<String, String, String>> container,
			SimpleAsyncTaskExecutor readers, ScheduledExecutorService reclaimSchedule, ExecutorService reclaimWorkers) {
	}

	public RedisStreamConsumers(RedisConnectionFactory connectionFactory, StringRedisTemplate redis,
			List<RedisStreamSubscription> subscriptions, RedisStreamsProperties properties) {
		this(connectionFactory, redis, () -> subscriptions, properties);
	}

	// Looked up on start: annotated methods are only known once every bean exists.
	RedisStreamConsumers(RedisConnectionFactory connectionFactory, StringRedisTemplate redis,
			Supplier<List<RedisStreamSubscription>> subscriptions, RedisStreamsProperties properties) {
		this.connectionFactory = connectionFactory;
		this.redis = redis;
		this.subscriptions = subscriptions;
		this.consumer = properties.consumer();
		this.reclaim = properties.reclaim();
		this.entryHandler = new RedisStreamEntryHandler(redis);
		this.reclaimer = new RedisStreamReclaimer(redis, entryHandler, reclaim.batchSize(), reclaim.maxDeliveries());
	}

	@Override
	public synchronized void start() {
		var subscriptions = List.copyOf(this.subscriptions.get());
		if (running != null || subscriptions.isEmpty()) {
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

		var workers = Executors.newFixedThreadPool(subscriptions.size(),
				new CustomizableThreadFactory("redis-stream-reclaim-"));
		var schedule = Executors.newSingleThreadScheduledExecutor(
				new CustomizableThreadFactory("redis-stream-reclaim-schedule-"));
		var interval = reclaim.interval().toMillis();
		schedule.scheduleWithFixedDelay(() -> requestReclaim(subscriptions, workers), interval, interval, TimeUnit.MILLISECONDS);
		running = new Running(container, readers, schedule, workers);
	}

	@Override
	public synchronized void stop() {
		var current = running;
		if (current == null) {
			return;
		}
		running = null;
		current.reclaimSchedule().shutdownNow();
		current.container().stop();
		current.readers().close();
		current.reclaimWorkers().shutdown();
		try {
			current.reclaimWorkers().awaitTermination(consumer.stopTimeout().toMillis(), TimeUnit.MILLISECONDS);
		}
		catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	@Override
	public boolean isRunning() {
		return running != null;
	}

	void reclaim(RedisStreamSubscription subscription, Duration abandonedAfter) {
		reclaimer.reclaim(subscription, abandonedAfter, () -> false);
	}

	private void register(StreamMessageListenerContainer<String, MapRecord<String, String, String>> container,
			RedisStreamSubscription subscription) {
		createGroupIfAbsent(subscription);
		entryHandler.verifySupported(subscription);
		container.register(StreamReadRequest.builder(StreamOffset.create(subscription.stream(), ReadOffset.lastConsumed()))
				.consumer(Consumer.from(subscription.group(), subscription.consumer()))
				.autoAcknowledge(false)
				.cancelOnError(e -> false)
				.errorHandler(e -> recover(subscription, e))
				.build(), entry -> entryHandler.handle(subscription, entry));
	}

	// The read loop retries at once, so an error that repeats immediately (the stream and its group deleted, a wrong
	// key type, a missing permission) would spin without the pause. Recreating the group is what clears the first.
	private void recover(RedisStreamSubscription subscription, Throwable cause) {
		log.error("Could not read or handle stream {}; unacknowledged entries are taken over later",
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

	// A stream still being scanned skips its turn, so a slow stream neither overlaps itself nor holds a second worker
	// that another stream needs.
	private void requestReclaim(List<RedisStreamSubscription> subscriptions, ExecutorService workers) {
		for (var subscription : subscriptions) {
			if (!reclaiming.add(subscription)) {
				continue;
			}
			try {
				workers.execute(() -> reclaimAndRelease(subscription, workers::isShutdown));
			}
			catch (RejectedExecutionException e) {
				reclaiming.remove(subscription);
			}
		}
	}

	private void reclaimAndRelease(RedisStreamSubscription subscription, BooleanSupplier stopped) {
		try {
			reclaimer.reclaim(subscription, reclaim.abandonedAfter(), stopped);
		}
		catch (RuntimeException e) {
			log.warn("Could not take over entries of stream {}: {}", subscription.stream(), e.getMessage());
		}
		finally {
			reclaiming.remove(subscription);
		}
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
