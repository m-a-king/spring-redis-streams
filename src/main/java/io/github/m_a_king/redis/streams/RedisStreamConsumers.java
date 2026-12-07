package io.github.m_a_king.redis.streams;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.concurrent.CustomizableThreadFactory;

import io.github.m_a_king.redis.streams.RedisStreamsProperties.ConsumerSettings;
import io.github.m_a_king.redis.streams.RedisStreamsProperties.ReclaimSettings;

/**
 * Reads every {@link RedisStreamSubscription} and periodically takes over entries other consumers abandoned.
 * <p>
 * Stopping happens in the lifecycle phase so entries being handled can finish before the connection factory closes its
 * connections.
 */
public class RedisStreamConsumers implements SmartLifecycle {

	private static final Logger log = LoggerFactory.getLogger(RedisStreamConsumers.class);

	private static final Duration UNUSED_AFTER = Duration.ofHours(1);
	private static final Duration REMOVAL_TIMEOUT = Duration.ofSeconds(1);

	private final StringRedisTemplate redis;
	private final Supplier<List<RedisStreamSubscription>> subscriptions;
	private final ConsumerSettings consumer;
	private final ReclaimSettings reclaim;
	private final RedisStreamEntryHandler entryHandler;
	private final RedisStreamReader reader;
	private final RedisStreamReclaimer reclaimer;
	private final UnusedConsumers unusedConsumers;

	private volatile @Nullable Running running;

	// Executors cannot be reopened once closed, so every start builds its own set.
	private record Running(List<ActiveSubscription> active, ExecutorService readers, ExecutorService reclaimWorkers,
			ScheduledExecutorService reclaimSchedule, ScheduledExecutorService renewals, AtomicBoolean cancelled) {
	}

	public RedisStreamConsumers(StringRedisTemplate redis, List<RedisStreamSubscription> subscriptions,
			RedisStreamsProperties properties) {
		this(redis, () -> subscriptions, properties);
	}

	// Looked up on start: annotated methods are only known once every bean exists.
	RedisStreamConsumers(StringRedisTemplate redis, Supplier<List<RedisStreamSubscription>> subscriptions,
			RedisStreamsProperties properties) {
		this.redis = redis;
		this.subscriptions = subscriptions;
		this.consumer = properties.consumer();
		this.reclaim = properties.reclaim();
		this.entryHandler = new RedisStreamEntryHandler(redis);
		this.reader = new RedisStreamReader(redis, entryHandler, consumer);
		this.reclaimer = new RedisStreamReclaimer(redis, entryHandler, reclaim);
		this.unusedConsumers = new UnusedConsumers(redis);
	}

	@Override
	public synchronized void start() {
		var active = subscriptions.get().stream().map(ActiveSubscription::new).toList();
		if (running != null || active.isEmpty()) {
			return;
		}
		verifyTogether(active.stream().map(ActiveSubscription::subscription).toList());
		active.forEach(each -> {
			reader.createGroupIfAbsent(each.subscription());
			entryHandler.verifySupported(each.subscription());
			unusedConsumers.removeIdle(each.subscription(), UNUSED_AFTER);
		});

		var cancelled = new AtomicBoolean();
		var readers = Executors.newFixedThreadPool(active.size(), new CustomizableThreadFactory("redis-stream-consumer-"));
		active.forEach(each -> readers.execute(() -> reader.read(each, readers::isShutdown, cancelled::get)));

		var workers = Executors.newFixedThreadPool(active.size(), new CustomizableThreadFactory("redis-stream-reclaim-"));
		var schedule = schedule("redis-stream-reclaim-schedule-", reclaim.interval(), () -> requestReclaim(active, workers));
		// Three chances within the time after which another instance takes over.
		var renewals = schedule("redis-stream-renew-", reclaim.abandonedAfter().dividedBy(3),
				() -> active.forEach(each -> each.renew(redis)));
		running = new Running(active, readers, workers, schedule, renewals, cancelled);
	}

	@Override
	public synchronized void stop() {
		var current = running;
		if (current == null) {
			return;
		}
		running = null;
		current.reclaimSchedule().shutdownNow();
		current.reclaimWorkers().shutdown();
		current.readers().shutdown();
		var deadline = System.nanoTime() + consumer.stopTimeout().toNanos();
		try {
			current.readers().awaitTermination(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
			current.reclaimWorkers().awaitTermination(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
		}
		catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
		current.cancelled().set(true);
		current.readers().shutdownNow();
		current.reclaimWorkers().shutdownNow();
		current.renewals().shutdownNow();
		if (current.readers().isTerminated() && current.reclaimWorkers().isTerminated()) {
			removeConsumers(current.active(), deadline);
		}
	}

	// Only what this application can see of itself. Subscriptions of other applications are theirs to match.
	private static void verifyTogether(List<RedisStreamSubscription> subscriptions) {
		var modesByStream = subscriptions.stream()
				.collect(Collectors.groupingBy(RedisStreamSubscription::stream, LinkedHashMap::new,
						Collectors.mapping(RedisStreamSubscription::acknowledgeMode, Collectors.toSet())));
		modesByStream.forEach((stream, modes) -> {
			if (modes.contains(AcknowledgeMode.ACKNOWLEDGE_AND_DELETE) && modes.contains(AcknowledgeMode.ACKNOWLEDGE)) {
				throw new IllegalStateException("Stream " + stream + " has subscriptions that acknowledge and delete and "
						+ "others that only acknowledge. An entry the deleting group acknowledged first would never be "
						+ "deleted, so every group of a stream needs ACKNOWLEDGE_AND_DELETE");
			}
		});
		var listenersByGroup = subscriptions.stream()
				.collect(Collectors.groupingBy(each -> List.of(each.stream(), each.group()), LinkedHashMap::new,
						Collectors.counting()));
		listenersByGroup.forEach((group, listeners) -> {
			if (listeners > 1) {
				log.warn("Group {} of stream {} has {} subscriptions. Each entry goes to only one of them", group.get(1),
						group.get(0), listeners);
			}
		});
	}

	@Override
	public boolean isRunning() {
		return running != null;
	}

	void reclaim(RedisStreamSubscription subscription, Duration abandonedAfter) {
		reclaimer.reclaim(new ActiveSubscription(subscription), abandonedAfter, () -> false);
	}

	private static ScheduledExecutorService schedule(String threadName, Duration interval, Runnable task) {
		var schedule = Executors.newSingleThreadScheduledExecutor(new CustomizableThreadFactory(threadName));
		var millis = Math.max(interval.toMillis(), 1);
		schedule.scheduleWithFixedDelay(task, millis, millis, TimeUnit.MILLISECONDS);
		return schedule;
	}

	// A stream still being scanned skips its turn, so a slow stream neither overlaps itself nor holds a second worker
	// that another stream needs.
	private void requestReclaim(List<ActiveSubscription> active, ExecutorService workers) {
		for (var each : active) {
			if (!each.beginScan()) {
				continue;
			}
			try {
				workers.execute(() -> reclaimAndRelease(each, workers::isShutdown));
			}
			// Rejected while stopping, or no thread to be had. Anything that escaped would end the schedule calling this.
			catch (Throwable e) {
				each.finishScan();
			}
		}
	}

	private void reclaimAndRelease(ActiveSubscription active, BooleanSupplier stopped) {
		try {
			reclaimer.reclaim(active, reclaim.abandonedAfter(), stopped);
		}
		catch (RuntimeException e) {
			log.warn("Could not take over entries of stream {}: {}", active.subscription().stream(),
					NestedExceptionUtils.getMostSpecificCause(e).getMessage());
		}
		finally {
			active.finishScan();
		}
	}

	// On a thread of its own, because with Redis gone every removal would wait for the command timeout and hold up the
	// shutdown. That wait only starts once Redis is asked: a thread given up on while this machine is still slow to get
	// there would go on after the connection factory closed.
	private void removeConsumers(List<ActiveSubscription> active, long deadline) {
		var asked = new CountDownLatch(1);
		var removal = new Thread(() -> {
			try {
				active.forEach(each -> unusedConsumers.removeOwn(each.subscription(), asked::countDown));
			}
			finally {
				asked.countDown();
			}
		}, "redis-stream-cleanup");
		removal.setDaemon(true);
		removal.start();
		try {
			asked.await(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
			removal.join(REMOVAL_TIMEOUT.toMillis());
		}
		catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}
}
