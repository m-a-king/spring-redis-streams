package io.github.m_a_king.redis.streams;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.stream.StreamListener;

class RedisStreamConsumersTest {

	private static final RedisStreamsProperties.ConsumerSettings READ_FAST = new RedisStreamsProperties.ConsumerSettings(
			Duration.ofMillis(200), 10, Duration.ofMillis(100), Duration.ofSeconds(5));

	private static final RedisStreamsProperties FAST = new RedisStreamsProperties(READ_FAST,
			new RedisStreamsProperties.ReclaimSettings(Duration.ofHours(1), Duration.ofSeconds(30), 100));

	@Test
	void deliversNewEntriesAndLeavesThemPendingUntilTheListenerAcknowledges() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		BlockingQueue<MapRecord<String, String, String>> received = new LinkedBlockingQueue<>();
		var consumers = new RedisStreamConsumers(factory, redis,
				List.of(new RedisStreamSubscription(stream, "g", "c1", received::add)), FAST);

		consumers.start();
		add(redis, stream, "n", "1");
		var entry = received.poll(5, TimeUnit.SECONDS);

		assertThat(entry).isNotNull();
		assertThat(entry.getValue()).containsEntry("n", "1");
		assertThat(redis.opsForStream().pending(stream, "g").getTotalPendingMessages()).isEqualTo(1);
		consumers.stop();
		factory.destroy();
	}

	@Test
	void keepsReadingAfterTheListenerThrows() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var calls = new AtomicInteger();
		BlockingQueue<String> received = new LinkedBlockingQueue<>();
		StreamListener<String, MapRecord<String, String, String>> failsFirst = entry -> {
			if (calls.getAndIncrement() == 0) {
				throw new IllegalStateException("first entry fails");
			}
			received.add(entry.getValue().get("n"));
		};
		var consumers = new RedisStreamConsumers(factory, redis,
				List.of(new RedisStreamSubscription(stream, "g", "c1", failsFirst)), FAST);

		consumers.start();
		add(redis, stream, "n", "1");
		add(redis, stream, "n", "2");

		assertThat(received.poll(5, TimeUnit.SECONDS)).isEqualTo("2");
		consumers.stop();
		factory.destroy();
	}

	@Test
	void keepsReadingAfterTheListenerThrowsAnError() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var calls = new AtomicInteger();
		BlockingQueue<String> received = new LinkedBlockingQueue<>();
		var consumers = new RedisStreamConsumers(factory, redis,
				List.of(new RedisStreamSubscription(stream, "g", "c1", entry -> {
					if (calls.getAndIncrement() == 0) {
						throw new NoClassDefFoundError("first entry fails");
					}
					received.add(entry.getValue().get("n"));
				})), FAST);

		consumers.start();
		add(redis, stream, "n", "1");
		add(redis, stream, "n", "2");

		assertThat(received.poll(5, TimeUnit.SECONDS)).isEqualTo("2");
		consumers.stop();
		factory.destroy();
	}

	@Test
	void takesOverAnEntryAnotherConsumerReadButNeverAcknowledged() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		BlockingQueue<MapRecord<String, String, String>> received = new LinkedBlockingQueue<>();
		var subscription = new RedisStreamSubscription(stream, "g", "c1", received::add);
		var consumers = new RedisStreamConsumers(factory, redis, List.of(subscription), FAST);
		add(redis, stream, "n", "1");
		redis.opsForStream().createGroup(stream, ReadOffset.from("0"), "g");
		readAsGoneConsumer(redis, stream);

		consumers.reclaim(subscription, Duration.ZERO);

		var entry = received.poll(1, TimeUnit.SECONDS);
		assertThat(entry).isNotNull();
		assertThat(entry.getValue()).containsEntry("n", "1");
		factory.destroy();
	}

	@Test
	void resumesReadingAfterTheStreamAndItsGroupAreDeleted() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		BlockingQueue<String> received = new LinkedBlockingQueue<>();
		var consumers = new RedisStreamConsumers(factory, redis,
				List.of(new RedisStreamSubscription(stream, "g", "c1", entry -> received.add(entry.getValue().get("n")))),
				FAST);
		consumers.start();
		add(redis, stream, "n", "1");
		assertThat(received.poll(5, TimeUnit.SECONDS)).isEqualTo("1");

		redis.delete(stream);
		var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
		String next = null;
		while (next == null && System.nanoTime() < deadline) {
			add(redis, stream, "n", "2");
			next = received.poll(500, TimeUnit.MILLISECONDS);
		}

		assertThat(next).isEqualTo("2");
		consumers.stop();
		factory.destroy();
	}

	@Test
	void stopWaitsForTheEntryBeingHandled() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var handling = new CountDownLatch(1);
		var finished = new AtomicBoolean();
		StreamListener<String, MapRecord<String, String, String>> slow = entry -> {
			handling.countDown();
			try {
				Thread.sleep(500);
			}
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				return;
			}
			finished.set(true);
		};
		var consumers = new RedisStreamConsumers(factory, redis,
				List.of(new RedisStreamSubscription(stream, "g", "c1", slow)), FAST);
		consumers.start();
		add(redis, stream, "n", "1");
		assertThat(handling.await(5, TimeUnit.SECONDS)).isTrue();

		consumers.stop();

		assertThat(finished).isTrue();
		factory.destroy();
	}

	@Test
	void takesOverAbandonedEntriesOnItsOwnSchedule() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		BlockingQueue<String> received = new LinkedBlockingQueue<>();
		var properties = new RedisStreamsProperties(READ_FAST,
				new RedisStreamsProperties.ReclaimSettings(Duration.ofMillis(200), Duration.ofMillis(200), 100));
		var consumers = new RedisStreamConsumers(factory, redis,
				List.of(new RedisStreamSubscription(stream, "g", "c1", entry -> received.add(entry.getValue().get("n")))),
				properties);
		redis.opsForStream().createGroup(stream, ReadOffset.from("0"), "g");
		add(redis, stream, "n", "1");
		readAsGoneConsumer(redis, stream);

		consumers.start();

		assertThat(received.poll(5, TimeUnit.SECONDS)).isEqualTo("1");
		consumers.stop();
		factory.destroy();
	}

	@Test
	void readsAgainAfterAStopAndAStart() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		BlockingQueue<String> received = new LinkedBlockingQueue<>();
		var consumers = new RedisStreamConsumers(factory, redis,
				List.of(new RedisStreamSubscription(stream, "g", "c1", entry -> received.add(entry.getValue().get("n")))),
				FAST);

		consumers.start();
		consumers.stop();
		consumers.start();
		add(redis, stream, "n", "1");

		assertThat(received.poll(5, TimeUnit.SECONDS)).isEqualTo("1");
		consumers.stop();
		factory.destroy();
	}

	@Test
	void pausesBetweenReadsThatFailAtOnce() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var properties = new RedisStreamsProperties(
				new RedisStreamsProperties.ConsumerSettings(Duration.ofMillis(200), 10, Duration.ofMillis(500),
						Duration.ofSeconds(5)),
				new RedisStreamsProperties.ReclaimSettings(Duration.ofHours(1), Duration.ofSeconds(30), 100));
		var consumers = new RedisStreamConsumers(factory, redis,
				List.of(new RedisStreamSubscription(stream, "g", "c1", entry -> {})), properties);
		consumers.start();
		redis.delete(stream);
		redis.opsForValue().set(stream, "not a stream");
		Thread.sleep(300);
		var before = readGroupCalls(redis);

		Thread.sleep(2000);

		assertThat(readGroupCalls(redis) - before).isLessThanOrEqualTo(6);
		consumers.stop();
		factory.destroy();
	}

	private static long readGroupCalls(StringRedisTemplate redis) {
		var stats = redis.execute((org.springframework.data.redis.core.RedisCallback<java.util.Properties>) connection ->
				connection.serverCommands().info("commandstats"));
		var line = stats.getProperty("cmdstat_xreadgroup", "calls=0,");
		return Long.parseLong(line.substring("calls=".length(), line.indexOf(',')));
	}

	private static void readAsGoneConsumer(StringRedisTemplate redis, String stream) {
		redis.<String, String> opsForStream().read(Consumer.from("g", "gone"),
				StreamOffset.create(stream, ReadOffset.lastConsumed()));
	}

	private static void add(StringRedisTemplate redis, String stream, String field, String value) {
		redis.opsForStream().add(StreamRecords.newRecord().in(stream).ofMap(Map.of(field, value)));
	}
}
