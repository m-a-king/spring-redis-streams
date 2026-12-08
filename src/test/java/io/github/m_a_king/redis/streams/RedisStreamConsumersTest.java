package io.github.m_a_king.redis.streams;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.StreamOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import org.springframework.data.redis.stream.StreamListener;
import org.testcontainers.containers.GenericContainer;

class RedisStreamConsumersTest {

	private static final RedisStreamsProperties.ConsumerSettings READ_FAST = new RedisStreamsProperties.ConsumerSettings(
			Duration.ofMillis(200), 10, Duration.ofMillis(100), Duration.ofSeconds(5));

	private static final RedisStreamsProperties FAST = new RedisStreamsProperties(READ_FAST,
			new RedisStreamsProperties.ReclaimSettings(Duration.ofHours(1), Duration.ofSeconds(30), 100, 10, 2, Duration.ofMinutes(10)));

	@Test
	void leavesAcknowledgingToTheListenerInManualMode() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		BlockingQueue<MapRecord<String, String, String>> received = new LinkedBlockingQueue<>();
		var consumers = new RedisStreamConsumers(redis,
				List.of(new RedisStreamSubscription(stream, "g", "c1", received::add)
						.withAcknowledgeMode(AcknowledgeMode.MANUAL)), FAST);

		consumers.start();
		add(redis, stream, "n", "1");
		var entry = received.poll(5, TimeUnit.SECONDS);
		consumers.stop();

		assertThat(entry).isNotNull();
		assertThat(entry.getValue()).containsEntry("n", "1");
		assertThat(pending(redis, stream, "g")).isEqualTo(1);
		factory.destroy();
	}

	@Test
	void acknowledgesAnEntryTheListenerHandledAndKeepsItInTheStream() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		BlockingQueue<MapRecord<String, String, String>> received = new LinkedBlockingQueue<>();
		var consumers = new RedisStreamConsumers(redis,
				List.of(new RedisStreamSubscription(stream, "g", "c1", received::add)), FAST);

		consumers.start();
		add(redis, stream, "n", "1");
		assertThat(received.poll(5, TimeUnit.SECONDS)).isNotNull();
		consumers.stop();

		assertThat(pending(redis, stream, "g")).isZero();
		assertThat(redis.opsForStream().size(stream)).isEqualTo(1);
		factory.destroy();
	}

	@Test
	void leavesAnEntryPendingWhenTheListenerThrows() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var called = new CountDownLatch(1);
		var consumers = new RedisStreamConsumers(redis,
				List.of(new RedisStreamSubscription(stream, "g", "c1", entry -> {
					called.countDown();
					throw new IllegalStateException("always fails");
				})), FAST);

		consumers.start();
		add(redis, stream, "n", "1");
		assertThat(called.await(5, TimeUnit.SECONDS)).isTrue();
		consumers.stop();

		assertThat(pending(redis, stream, "g")).isEqualTo(1);
		factory.destroy();
	}

	@Test
	void refusesToStartWhenRedisCannotDeleteAcknowledgedEntries() {
		try (var old = new GenericContainer<>("redis:7.4-alpine").withExposedPorts(6379)) {
			old.start();
			var factory = new LettuceConnectionFactory(old.getHost(), old.getMappedPort(6379));
			factory.afterPropertiesSet();
			factory.start();
			var consumers = new RedisStreamConsumers(RedisContainer.template(factory),
					List.of(new RedisStreamSubscription("s", "g", "c1", entry -> {})
							.withAcknowledgeMode(AcknowledgeMode.ACKNOWLEDGE_AND_DELETE)), FAST);

			assertThatThrownBy(consumers::start).rootCause().hasMessageContaining("unknown command");
			factory.destroy();
		}
	}

	@Test
	void deletesAnEntryOnlyAfterEveryGroupAcknowledgedIt() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		BlockingQueue<MapRecord<String, String, String>> received = new LinkedBlockingQueue<>();
		var subscription = new RedisStreamSubscription(stream, "g1", "c1", received::add)
				.withAcknowledgeMode(AcknowledgeMode.ACKNOWLEDGE_AND_DELETE);
		var first = new RedisStreamConsumers(redis, List.of(subscription), FAST);
		var second = new RedisStreamConsumers(redis, List.of(new RedisStreamSubscription(stream, "g2", "c1",
				received::add).withAcknowledgeMode(AcknowledgeMode.ACKNOWLEDGE_AND_DELETE)), FAST);
		add(redis, stream, "n", "1");
		redis.opsForStream().createGroup(stream, ReadOffset.from("0"), "g2");

		first.start();
		assertThat(received.poll(5, TimeUnit.SECONDS)).isNotNull();
		first.stop();
		var afterFirst = redis.opsForStream().size(stream);
		second.start();
		assertThat(received.poll(5, TimeUnit.SECONDS)).isNotNull();
		second.stop();

		assertThat(afterFirst).isEqualTo(1);
		assertThat(redis.opsForStream().size(stream)).isZero();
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
		var consumers = new RedisStreamConsumers(redis,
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
		var consumers = new RedisStreamConsumers(redis,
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
		var consumers = new RedisStreamConsumers(redis, List.of(subscription), FAST);
		add(redis, stream, "n", "1");
		redis.opsForStream().createGroup(stream, ReadOffset.from("0"), "g");
		readAsGoneConsumer(redis, stream);

		consumers.reclaim(subscription, Duration.ZERO);

		var entry = received.poll(1, TimeUnit.SECONDS);
		assertThat(entry).isNotNull();
		assertThat(entry.getValue()).containsEntry("n", "1");
		assertThat(pending(redis, stream, "g")).isZero();
		factory.destroy();
	}

	@Test
	void resumesReadingAfterTheStreamAndItsGroupAreDeleted() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		BlockingQueue<String> received = new LinkedBlockingQueue<>();
		var consumers = new RedisStreamConsumers(redis,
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
		var consumers = new RedisStreamConsumers(redis,
				List.of(new RedisStreamSubscription(stream, "g", "c1", slow)), FAST);
		consumers.start();
		add(redis, stream, "n", "1");
		assertThat(handling.await(5, TimeUnit.SECONDS)).isTrue();

		consumers.stop();

		assertThat(finished).isTrue();
		factory.destroy();
	}

	@Test
	void takesOverEveryAbandonedEntryInOrderOneAtATime() {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var handled = new ArrayList<String>();
		var deliveriesOfLast = new ArrayList<Long>();
		var subscription = new RedisStreamSubscription(stream, "g", "c1", entry -> {
			handled.add(entry.getValue().get("n"));
			var all = redis.opsForStream().pending(stream, "g", Range.unbounded(), 100).toList();
			deliveriesOfLast.add(all.get(all.size() - 1).getTotalDeliveryCount());
			throw new IllegalStateException("always fails");
		});
		var twoAtOnce = new RedisStreamsProperties(READ_FAST,
				new RedisStreamsProperties.ReclaimSettings(Duration.ofHours(1), Duration.ofSeconds(30), 2, 10, 2, Duration.ofMinutes(10)));
		var consumers = new RedisStreamConsumers(redis, List.of(subscription), twoAtOnce);
		redis.opsForStream().createGroup(stream, ReadOffset.from("0"), "g");
		for (int i = 1; i <= 5; i++) {
			add(redis, stream, "n", String.valueOf(i));
		}
		readAsGoneConsumer(redis, stream);

		consumers.reclaim(subscription, Duration.ZERO);

		assertThat(handled).containsExactly("1", "2", "3", "4", "5");
		assertThat(deliveriesOfLast).containsExactly(1L, 1L, 1L, 1L, 2L);
		factory.destroy();
	}

	@Test
	void takesOverAbandonedEntriesOnItsOwnSchedule() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		BlockingQueue<String> received = new LinkedBlockingQueue<>();
		var properties = new RedisStreamsProperties(READ_FAST,
				new RedisStreamsProperties.ReclaimSettings(Duration.ofMillis(200), Duration.ofMillis(200), 100, 10, 2, Duration.ofMinutes(10)));
		var consumers = new RedisStreamConsumers(redis,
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
	void handsAnEntryThatUsedUpItsDeliveriesToTheExhaustedHandlerInsteadOfTheListener() {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var listenerCalls = new AtomicInteger();
		var exhausted = new ArrayList<String>();
		var subscription = new RedisStreamSubscription(stream, "g", "c1", entry -> {
			listenerCalls.incrementAndGet();
			throw new IllegalStateException("always fails");
		}).withAcknowledgeMode(AcknowledgeMode.ACKNOWLEDGE_AND_DELETE)
				.withExhaustedHandler(given -> exhausted.add(given.entry().getValue().get("n")));
		var consumers = new RedisStreamConsumers(redis, List.of(subscription), threeDeliveries());
		redis.opsForStream().createGroup(stream, ReadOffset.from("0"), "g");
		add(redis, stream, "n", "1");
		readAsGoneConsumer(redis, stream);

		for (int i = 0; i < 5; i++) {
			consumers.reclaim(subscription, Duration.ZERO);
		}

		assertThat(listenerCalls).hasValue(2);
		assertThat(exhausted).containsExactly("1");
		assertThat(pending(redis, stream, "g")).isZero();
		assertThat(redis.opsForStream().size(stream)).isEqualTo(1);
		factory.destroy();
	}

	@Test
	void acknowledgesAnExhaustedEntryAndKeepsItInTheStreamWithoutAHandler() {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var subscription = new RedisStreamSubscription(stream, "g", "c1", entry -> {
			throw new IllegalStateException("always fails");
		}).withAcknowledgeMode(AcknowledgeMode.ACKNOWLEDGE_AND_DELETE);
		var consumers = new RedisStreamConsumers(redis, List.of(subscription), threeDeliveries());
		redis.opsForStream().createGroup(stream, ReadOffset.from("0"), "g");
		add(redis, stream, "n", "1");
		readAsGoneConsumer(redis, stream);

		for (int i = 0; i < 3; i++) {
			consumers.reclaim(subscription, Duration.ZERO);
		}

		assertThat(pending(redis, stream, "g")).isZero();
		assertThat(redis.opsForStream().size(stream)).isEqualTo(1);
		factory.destroy();
	}

	@Test
	void callsTheExhaustedHandlerAgainWhenItThrows() {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var calls = new AtomicInteger();
		var subscription = new RedisStreamSubscription(stream, "g", "c1", entry -> {
			throw new IllegalStateException("always fails");
		}).withExhaustedHandler(entry -> {
			if (calls.getAndIncrement() == 0) {
				throw new IllegalStateException("first call fails");
			}
		});
		var consumers = new RedisStreamConsumers(redis, List.of(subscription), threeDeliveries());
		redis.opsForStream().createGroup(stream, ReadOffset.from("0"), "g");
		add(redis, stream, "n", "1");
		readAsGoneConsumer(redis, stream);

		for (int i = 0; i < 6; i++) {
			consumers.reclaim(subscription, Duration.ZERO);
		}

		assertThat(calls).hasValue(2);
		assertThat(pending(redis, stream, "g")).isZero();
		factory.destroy();
	}

	@Test
	void leavesEntriesAnInstanceStillWorksOnOrWaitsForToThatInstance() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		BlockingQueue<String> handled = new LinkedBlockingQueue<>();
		var exhausted = new AtomicInteger();
		StreamListener<String, MapRecord<String, String, String>> slow = entry -> {
			handled.add(entry.getValue().get("n"));
			sleep(700);
		};
		var properties = new RedisStreamsProperties(READ_FAST,
				new RedisStreamsProperties.ReclaimSettings(Duration.ofMillis(50), Duration.ofMillis(300), 100, 2, 2, Duration.ofMinutes(10)));
		var first = new RedisStreamConsumers(redis,
				List.of(new RedisStreamSubscription(stream, "g", "c1", slow)
						.withExhaustedHandler(entry -> exhausted.incrementAndGet())), properties);
		var second = new RedisStreamConsumers(redis,
				List.of(new RedisStreamSubscription(stream, "g", "c2", slow)
						.withExhaustedHandler(entry -> exhausted.incrementAndGet())), properties);
		for (int i = 1; i <= 3; i++) {
			add(redis, stream, "n", String.valueOf(i));
		}

		first.start();
		assertThat(handled.poll(5, TimeUnit.SECONDS)).isEqualTo("1");
		second.start();
		Thread.sleep(2500);
		first.stop();
		second.stop();

		assertThat(handled).containsExactly("2", "3");
		assertThat(exhausted).hasValue(0);
		assertThat(pending(redis, stream, "g")).isZero();
		factory.destroy();
	}

	@Test
	void doesNotCountRenewingAnEntryAsADelivery() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var called = new CountDownLatch(1);
		var properties = new RedisStreamsProperties(READ_FAST,
				new RedisStreamsProperties.ReclaimSettings(Duration.ofHours(1), Duration.ofMillis(300), 100, 10, 2, Duration.ofMinutes(10)));
		var consumers = new RedisStreamConsumers(redis, List.of(new RedisStreamSubscription(stream, "g", "c1", entry -> {
			called.countDown();
			sleep(1500);
		})), properties);

		consumers.start();
		add(redis, stream, "n", "1");
		assertThat(called.await(5, TimeUnit.SECONDS)).isTrue();
		Thread.sleep(1000);
		var entry = redis.opsForStream().pending(stream, "g", Range.unbounded(), 1).get(0);
		consumers.stop();

		assertThat(entry.getTotalDeliveryCount()).isEqualTo(1);
		assertThat(entry.getElapsedTimeSinceLastDelivery()).isLessThan(Duration.ofMillis(400));
		factory.destroy();
	}

	@Test
	void deliversAFailedEntryAgainAlthoughTheInstanceIsAlive() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var calls = new AtomicInteger();
		var succeeded = new CountDownLatch(1);
		var properties = new RedisStreamsProperties(READ_FAST,
				new RedisStreamsProperties.ReclaimSettings(Duration.ofMillis(50), Duration.ofMillis(300), 100, 10, 2, Duration.ofMinutes(10)));
		var consumers = new RedisStreamConsumers(redis, List.of(new RedisStreamSubscription(stream, "g", "c1", entry -> {
			if (calls.getAndIncrement() == 0) {
				throw new IllegalStateException("first delivery fails");
			}
			succeeded.countDown();
		})), properties);

		consumers.start();
		add(redis, stream, "n", "1");

		assertThat(succeeded.await(5, TimeUnit.SECONDS)).isTrue();
		consumers.stop();
		factory.destroy();
	}

	@Test
	void removesItsConsumerOnStopUnlessEntriesArePending() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var failed = new CountDownLatch(1);
		BlockingQueue<MapRecord<String, String, String>> received = new LinkedBlockingQueue<>();
		var consumers = new RedisStreamConsumers(redis,
				List.of(new RedisStreamSubscription(stream, "succeeds", "c1", received::add),
						new RedisStreamSubscription(stream, "fails", "c1", entry -> {
							failed.countDown();
							throw new IllegalStateException("always fails");
						})), FAST);

		consumers.start();
		add(redis, stream, "n", "1");
		assertThat(received.poll(5, TimeUnit.SECONDS)).isNotNull();
		assertThat(failed.await(5, TimeUnit.SECONDS)).isTrue();
		consumers.stop();

		assertThat(consumerNames(redis, stream, "succeeds")).isEmpty();
		assertThat(consumerNames(redis, stream, "fails")).containsExactly("c1");
		assertThat(pending(redis, stream, "fails")).isEqualTo(1);
		factory.destroy();
	}

	@Test
	@ExtendWith(OutputCaptureExtension.class)
	void removesItsConsumerOnStopWhenThisMachineIsSlowToAskRedis(CapturedOutput output) throws Exception {
		var factory = RedisContainer.connectionFactory();
		var slow = new AtomicBoolean();
		var redis = new StringRedisTemplate(factory) {

			@Override
			protected RedisConnection preProcessConnection(RedisConnection connection, boolean existingConnection) {
				if (slow.get()) {
					sleep(1500);
				}
				return super.preProcessConnection(connection, existingConnection);
			}
		};
		var observerFactory = RedisContainer.connectionFactory();
		var observer = RedisContainer.template(observerFactory);
		var stream = "s-" + UUID.randomUUID();
		var consumers = new RedisStreamConsumers(redis,
				List.of(new RedisStreamSubscription(stream, "g", "c1", entry -> {})), FAST);
		consumers.start();
		Thread.sleep(500);
		assertThat(consumerNames(observer, stream, "g")).containsExactly("c1");

		slow.set(true);
		consumers.stop();
		// What the application context does next.
		factory.destroy();

		assertThat(consumerNames(observer, stream, "g")).isEmpty();
		assertThat(output).doesNotContain("Could not remove unused consumers");
		observerFactory.destroy();
	}

	@Test
	void removesOnlyIdleConsumersWithoutPendingEntries() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var subscription = new RedisStreamSubscription(stream, "g", "c1", entry -> {});
		redis.opsForStream().createGroup(stream, ReadOffset.from("0"), "g");
		add(redis, stream, "n", "1");
		readAsGoneConsumer(redis, stream);
		redis.<String, String> opsForStream().read(Consumer.from("g", "unused"),
				StreamOffset.create(stream, ReadOffset.lastConsumed()));
		Thread.sleep(300);
		redis.<String, String> opsForStream().read(Consumer.from("g", "active"),
				StreamOffset.create(stream, ReadOffset.lastConsumed()));

		new UnusedConsumers(redis).removeIdle(subscription, Duration.ofMillis(250));

		assertThat(consumerNames(redis, stream, "g")).containsExactlyInAnyOrder("gone", "active");
		assertThat(pending(redis, stream, "g")).isEqualTo(1);
		factory.destroy();
	}

	@Test
	void keepsReadingAfterAListenerLeftTheThreadInterrupted() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		BlockingQueue<String> received = new LinkedBlockingQueue<>();
		var pausesLongAfterAFailure = new RedisStreamsProperties(
				new RedisStreamsProperties.ConsumerSettings(Duration.ofMillis(200), 10, Duration.ofSeconds(10),
						Duration.ofSeconds(5)),
				new RedisStreamsProperties.ReclaimSettings(Duration.ofHours(1), Duration.ofSeconds(30), 100, 10, 2, Duration.ofMinutes(10)));
		var consumers = new RedisStreamConsumers(redis, List.of(new RedisStreamSubscription(stream, "g", "c1", entry -> {
			received.add(entry.getValue().get("n"));
			Thread.currentThread().interrupt();
		})), pausesLongAfterAFailure);

		consumers.start();
		add(redis, stream, "n", "1");
		assertThat(received.poll(5, TimeUnit.SECONDS)).isEqualTo("1");
		add(redis, stream, "n", "2");
		assertThat(received.poll(5, TimeUnit.SECONDS)).isEqualTo("2");
		add(redis, stream, "n", "3");
		assertThat(received.poll(5, TimeUnit.SECONDS)).isEqualTo("3");
		consumers.stop();

		assertThat(pending(redis, stream, "g")).isZero();
		factory.destroy();
	}

	@Test
	void clearsTheInterruptAListenerLeftBeforeAcknowledging() {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		redis.opsForStream().createGroup(stream, ReadOffset.from("0"), "g");
		add(redis, stream, "n", "1");
		var entry = redis.<String, String> opsForStream()
				.read(Consumer.from("g", "c1"), StreamOffset.create(stream, ReadOffset.lastConsumed())).get(0);

		new RedisStreamEntryHandler(redis).handle(
				new RedisStreamSubscription(stream, "g", "c1", ignored -> Thread.currentThread().interrupt()), entry);

		assertThat(Thread.interrupted()).isFalse();
		assertThat(pending(redis, stream, "g")).isZero();
		factory.destroy();
	}

	@Test
	void readsAgainAfterErrorsWhileReadingAndRecovering() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var failures = new AtomicInteger(6);
		var redis = new StringRedisTemplate(factory) {

			@Override
			public <HK, HV> StreamOperations<String, HK, HV> opsForStream() {
				if (Thread.currentThread().getName().startsWith("redis-stream-consumer-") && failures.getAndDecrement() > 0) {
					throw new OutOfMemoryError("recovering fails");
				}
				return super.opsForStream();
			}

			@Override
			public org.springframework.data.redis.connection.RedisConnectionFactory getRequiredConnectionFactory() {
				if (Thread.currentThread().getName().startsWith("redis-stream-consumer-") && failures.getAndDecrement() > 0) {
					throw new OutOfMemoryError("reading fails");
				}
				return super.getRequiredConnectionFactory();
			}
		};
		var stream = "s-" + UUID.randomUUID();
		BlockingQueue<String> received = new LinkedBlockingQueue<>();
		var consumers = new RedisStreamConsumers(redis,
				List.of(new RedisStreamSubscription(stream, "g", "c1", entry -> received.add(entry.getValue().get("n")))),
				FAST);

		consumers.start();
		add(redis, stream, "n", "1");

		assertThat(received.poll(5, TimeUnit.SECONDS)).isEqualTo("1");
		assertThat(failures).hasNegativeValue();
		consumers.stop();
		factory.destroy();
	}

	@Test
	void handlesTheRestOfABatchAfterAnErrorWhileAcknowledging() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var acknowledgements = new AtomicInteger();
		var failsFirst = new StringRedisTemplate(factory) {

			@Override
			@SuppressWarnings("unchecked")
			public <HK, HV> StreamOperations<String, HK, HV> opsForStream() {
				StreamOperations<String, HK, HV> operations = super.opsForStream();
				return (StreamOperations<String, HK, HV>) Proxy.newProxyInstance(getClass().getClassLoader(),
						new Class<?>[] { StreamOperations.class }, (proxy, method, arguments) -> {
							if (method.getName().equals("acknowledge") && acknowledgements.getAndIncrement() == 0) {
								throw new OutOfMemoryError("first acknowledgement fails");
							}
							try {
								return method.invoke(operations, arguments);
							}
							catch (InvocationTargetException e) {
								throw e.getCause();
							}
						});
			}
		};
		BlockingQueue<String> received = new LinkedBlockingQueue<>();
		for (int i = 1; i <= 3; i++) {
			add(redis, stream, "n", String.valueOf(i));
		}
		var consumers = new RedisStreamConsumers(failsFirst,
				List.of(new RedisStreamSubscription(stream, "g", "c1", entry -> received.add(entry.getValue().get("n")))),
				FAST);

		consumers.start();
		assertThat(received.poll(5, TimeUnit.SECONDS)).isEqualTo("1");
		assertThat(received.poll(5, TimeUnit.SECONDS)).isEqualTo("2");
		assertThat(received.poll(5, TimeUnit.SECONDS)).isEqualTo("3");
		consumers.stop();

		assertThat(pending(redis, stream, "g")).isEqualTo(1);
		factory.destroy();
	}

	@Test
	void leavesTheRestOfABatchPendingWhenStoppingTakesTooLong() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var handled = new CopyOnWriteArrayList<String>();
		var started = new CountDownLatch(1);
		var properties = new RedisStreamsProperties(
				new RedisStreamsProperties.ConsumerSettings(Duration.ofMillis(200), 10, Duration.ofMillis(100),
						Duration.ofMillis(300)),
				new RedisStreamsProperties.ReclaimSettings(Duration.ofHours(1), Duration.ofSeconds(30), 100, 10, 2, Duration.ofMinutes(10)));
		for (int i = 1; i <= 3; i++) {
			add(redis, stream, "n", String.valueOf(i));
		}
		var consumers = new RedisStreamConsumers(redis, List.of(new RedisStreamSubscription(stream, "g", "c1", entry -> {
			handled.add(entry.getValue().get("n"));
			started.countDown();
			var end = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
			while (System.nanoTime() < end) {
				sleep(10);
				Thread.interrupted();
			}
		})), properties);

		consumers.start();
		assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
		var before = System.nanoTime();
		consumers.stop();
		var stopTook = Duration.ofNanos(System.nanoTime() - before);
		Thread.sleep(1500);

		assertThat(stopTook).isLessThan(Duration.ofMillis(900));
		assertThat(handled).containsExactly("1");
		assertThat(pending(redis, stream, "g")).isEqualTo(2);
		assertThat(consumerNames(redis, stream, "g")).containsExactly("c1");
		factory.destroy();
	}

	@Test
	void doesNotHoldUpTheShutdownWhenRedisDoesNotAnswer() {
		try (var redisServer = new GenericContainer<>("redis:8.10-alpine").withExposedPorts(6379)) {
			redisServer.start();
			var factory = new LettuceConnectionFactory(
					new RedisStandaloneConfiguration(redisServer.getHost(), redisServer.getMappedPort(6379)),
					LettuceClientConfiguration.builder().commandTimeout(Duration.ofSeconds(2)).build());
			factory.afterPropertiesSet();
			factory.start();
			var subscriptions = Stream.of("s1", "s2", "s3", "s4")
					.map(stream -> new RedisStreamSubscription(stream, "g", "c1", entry -> {}))
					.toList();
			var consumers = new RedisStreamConsumers(RedisContainer.template(factory), subscriptions, FAST);
			consumers.start();
			// Paused rather than stopped: no answer at all, instead of a connection that may be refused at once.
			var docker = redisServer.getDockerClient();
			docker.pauseContainerCmd(redisServer.getContainerId()).exec();

			var before = System.nanoTime();
			consumers.stop();
			var stopTook = Duration.ofNanos(System.nanoTime() - before);
			docker.unpauseContainerCmd(redisServer.getContainerId()).exec();

			assertThat(stopTook).isLessThan(Duration.ofSeconds(5));
			factory.destroy();
		}
	}

	record CountingListener(List<String> calls) implements StreamListener<String, MapRecord<String, String, String>> {

		@Override
		public void onMessage(MapRecord<String, String, String> entry) {
			calls.add(entry.getValue().get("n"));
			if (calls.size() == 1) {
				throw new IllegalStateException("first delivery fails");
			}
		}
	}

	@Test
	void deliversAFailedEntryAgainWhenTheListenerChangesItsHashCode() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var calls = new CopyOnWriteArrayList<String>();
		var properties = new RedisStreamsProperties(READ_FAST,
				new RedisStreamsProperties.ReclaimSettings(Duration.ofMillis(50), Duration.ofMillis(300), 100, 10, 2, Duration.ofMinutes(10)));
		var consumers = new RedisStreamConsumers(redis,
				List.of(new RedisStreamSubscription(stream, "g", "c1", new CountingListener(calls))), properties);

		consumers.start();
		add(redis, stream, "n", "1");
		var end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
		while (calls.size() < 2 && System.nanoTime() < end) {
			Thread.sleep(50);
		}
		consumers.stop();

		assertThat(calls).containsExactly("1", "1");
		assertThat(pending(redis, stream, "g")).isZero();
		factory.destroy();
	}

	@Test
	void renewsUnderTheKeyTheTemplateWritesTo() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = new StringRedisTemplate(factory);
		redis.setKeySerializer(new StringRedisSerializer() {

			@Override
			public byte[] serialize(String key) {
				return super.serialize("prefix:" + key);
			}
		});
		var stream = "s-" + UUID.randomUUID();
		var subscription = new RedisStreamSubscription(stream, "g", "gone", entry -> {});
		redis.opsForStream().createGroup(stream, ReadOffset.from("0"), "g");
		add(redis, stream, "n", "1");
		var entry = redis.<String, String> opsForStream()
				.read(Consumer.from("g", "gone"), StreamOffset.create(stream, ReadOffset.lastConsumed())).get(0);
		var active = new ActiveSubscription(subscription);
		active.begin(List.of(entry.getId()));
		Thread.sleep(500);

		active.renew(redis);

		assertThat(active.isUnfinished(entry.getId())).isTrue();
		assertThat(redis.opsForStream().pending(stream, "g", Range.unbounded(), 1).get(0).getElapsedTimeSinceLastDelivery())
				.isLessThan(Duration.ofMillis(400));
		factory.destroy();
	}

	@Test
	void handlesAWaitingEntryThatWasTrimmedFromTheStream() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var handled = new CopyOnWriteArrayList<String>();
		var started = new CountDownLatch(1);
		var properties = new RedisStreamsProperties(READ_FAST,
				new RedisStreamsProperties.ReclaimSettings(Duration.ofHours(1), Duration.ofMillis(300), 100, 10, 2, Duration.ofMinutes(10)));
		for (int i = 1; i <= 3; i++) {
			add(redis, stream, "n", String.valueOf(i));
		}
		var consumers = new RedisStreamConsumers(redis, List.of(new RedisStreamSubscription(stream, "g", "c1", entry -> {
			handled.add(entry.getValue().get("n"));
			if (started.getCount() > 0) {
				started.countDown();
				sleep(1000);
			}
		})), properties);

		consumers.start();
		assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
		redis.opsForStream().trim(stream, 0);
		consumers.stop();

		assertThat(handled).containsExactly("1", "2", "3");
		factory.destroy();
	}

	@Test
	void skipsAWaitingEntryThatSomeoneElseFinished() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var handled = new CopyOnWriteArrayList<String>();
		var started = new CountDownLatch(1);
		var properties = new RedisStreamsProperties(READ_FAST,
				new RedisStreamsProperties.ReclaimSettings(Duration.ofHours(1), Duration.ofMillis(300), 100, 10, 2, Duration.ofMinutes(10)));
		add(redis, stream, "n", "1");
		var second = redis.opsForStream().add(StreamRecords.newRecord().in(stream).ofMap(Map.of("n", "2")));
		var consumers = new RedisStreamConsumers(redis, List.of(new RedisStreamSubscription(stream, "g", "c1", entry -> {
			handled.add(entry.getValue().get("n"));
			started.countDown();
			sleep(1000);
		})), properties);

		consumers.start();
		assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
		redis.opsForStream().acknowledge(stream, "g", second);
		consumers.stop();

		assertThat(handled).containsExactly("1");
		factory.destroy();
	}

	@Test
	void readsAgainAfterAStopAndAStart() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		BlockingQueue<String> received = new LinkedBlockingQueue<>();
		var consumers = new RedisStreamConsumers(redis,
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
				new RedisStreamsProperties.ReclaimSettings(Duration.ofHours(1), Duration.ofSeconds(30), 100, 10, 2, Duration.ofMinutes(10)));
		var consumers = new RedisStreamConsumers(redis,
				List.of(new RedisStreamSubscription(stream, "g", "c1", entry -> {})), properties);
		consumers.start();
		redis.delete(stream);
		redis.opsForValue().set(stream, "not a stream");
		Thread.sleep(300);
		var before = readGroupCalls(redis);

		Thread.sleep(2000);

		assertThat(readGroupCalls(redis) - before).isBetween(1L, 6L);
		consumers.stop();
		factory.destroy();
	}

	@Test
	void readsOnOneConnectionInsteadOfOpeningOneForEveryRead() throws Exception {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var consumers = new RedisStreamConsumers(redis,
				List.of(new RedisStreamSubscription(stream, "g", "c1", entry -> {})), FAST);
		consumers.start();
		Thread.sleep(500);
		var readsBefore = readGroupCalls(redis);
		var connectionsBefore = connectionsOpened(redis);

		Thread.sleep(2000);

		assertThat(readGroupCalls(redis) - readsBefore).isGreaterThanOrEqualTo(5);
		assertThat(connectionsOpened(redis) - connectionsBefore).isZero();
		consumers.stop();
		factory.destroy();
	}

	@Test
	@ExtendWith(OutputCaptureExtension.class)
	void readsOnANewConnectionAfterTheOneItKeptFailed(CapturedOutput output) throws Exception {
		var withoutReconnecting = LettuceClientConfiguration.builder()
				.clientOptions(io.lettuce.core.ClientOptions.builder().autoReconnect(false).build())
				.build();
		var factory = new LettuceConnectionFactory(new RedisStandaloneConfiguration(RedisContainer.REDIS.getHost(),
				RedisContainer.REDIS.getMappedPort(6379)), withoutReconnecting);
		factory.afterPropertiesSet();
		factory.start();
		var redis = RedisContainer.template(factory);
		var observerFactory = RedisContainer.connectionFactory();
		var observer = RedisContainer.template(observerFactory);
		var stream = "s-" + UUID.randomUUID();
		BlockingQueue<String> received = new LinkedBlockingQueue<>();
		var consumers = new RedisStreamConsumers(redis,
				List.of(new RedisStreamSubscription(stream, "g", "c1", entry -> received.add(entry.getValue().get("n")))),
				FAST);
		consumers.start();
		Thread.sleep(500);

		var reading = observer.getClientList().stream()
				.filter(client -> "xreadgroup".equals(client.getLastCommand()))
				.toList();
		reading.forEach(client -> {
			var address = client.getAddressPort().split(":");
			observer.killClient(address[0], Integer.parseInt(address[1]));
		});
		add(observer, stream, "n", "1");

		assertThat(reading).hasSize(1);
		assertThat(received.poll(5, TimeUnit.SECONDS)).isEqualTo("1");
		assertThat(output).contains("Could not read stream " + stream)
				.contains("Reading stream " + stream + " again after");
		consumers.stop();
		factory.destroy();
		observerFactory.destroy();
	}

	@Test
	void borrowsAConnectionOnlyWhileReadingWhenTheFactoryPools() throws Exception {
		var pool = new org.apache.commons.pool2.impl.GenericObjectPoolConfig<io.lettuce.core.api.StatefulConnection<?, ?>>();
		pool.setMaxTotal(2);
		pool.setMaxWait(Duration.ofSeconds(2));
		var factory = new LettuceConnectionFactory(new RedisStandaloneConfiguration(RedisContainer.REDIS.getHost(),
				RedisContainer.REDIS.getMappedPort(6379)),
				org.springframework.data.redis.connection.lettuce.LettucePoolingClientConfiguration.builder()
						.poolConfig(pool).build());
		factory.afterPropertiesSet();
		factory.start();
		var redis = RedisContainer.template(factory);
		BlockingQueue<String> received = new LinkedBlockingQueue<>();
		var streams = Stream.generate(() -> "s-" + UUID.randomUUID()).limit(4).toList();
		var consumers = new RedisStreamConsumers(redis, streams.stream()
				.map(stream -> new RedisStreamSubscription(stream, "g", "c1", entry -> received.add(entry.getStream())))
				.toList(), FAST);
		consumers.start();
		Thread.sleep(500);

		streams.forEach(stream -> add(redis, stream, "n", "1"));

		var served = new ArrayList<String>();
		for (int i = 0; i < streams.size(); i++) {
			served.add(received.poll(5, TimeUnit.SECONDS));
		}
		assertThat(served).containsExactlyInAnyOrderElementsOf(streams);
		consumers.stop();
		factory.destroy();
	}

	@Test
	void waitsLongerBeforeEveryFurtherDelivery() {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var handled = new ArrayList<String>();
		var subscription = new RedisStreamSubscription(stream, "g", "c1", entry -> handled.add(entry.getValue().get("n")));
		var consumers = new RedisStreamConsumers(redis, List.of(subscription), FAST);
		redis.opsForStream().createGroup(stream, ReadOffset.from("0"), "g");
		add(redis, stream, "n", "delivered twice");
		readAsGoneConsumer(redis, stream);
		deliverAgainToGoneConsumer(redis, stream);
		add(redis, stream, "n", "delivered once");
		readAsGoneConsumer(redis, stream);
		sleep(700);

		consumers.reclaim(subscription, Duration.ofMillis(500));
		var afterTheFirstWait = List.copyOf(handled);
		sleep(500);
		consumers.reclaim(subscription, Duration.ofMillis(500));

		assertThat(afterTheFirstWait).containsExactly("delivered once");
		assertThat(handled).containsExactly("delivered once", "delivered twice");
		factory.destroy();
	}

	@Test
	void doesNotWaitLongerThanTheLongestBackoff() {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var handled = new ArrayList<String>();
		var subscription = new RedisStreamSubscription(stream, "g", "c1", entry -> handled.add(entry.getValue().get("n")));
		var cappedAtOnce = new RedisStreamsProperties(READ_FAST, new RedisStreamsProperties.ReclaimSettings(
				Duration.ofHours(1), Duration.ofSeconds(30), 100, 10, 2, Duration.ofMillis(500)));
		var consumers = new RedisStreamConsumers(redis, List.of(subscription), cappedAtOnce);
		redis.opsForStream().createGroup(stream, ReadOffset.from("0"), "g");
		add(redis, stream, "n", "delivered five times");
		readAsGoneConsumer(redis, stream);
		for (int i = 0; i < 4; i++) {
			deliverAgainToGoneConsumer(redis, stream);
		}
		sleep(700);

		consumers.reclaim(subscription, Duration.ofMillis(500));

		assertThat(handled).containsExactly("delivered five times");
		factory.destroy();
	}

	@Test
	void growsTheWaitByTheConfiguredMultiplier() {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var handled = new ArrayList<String>();
		var subscription = new RedisStreamSubscription(stream, "g", "c1", entry -> handled.add(entry.getValue().get("n")));
		var constant = new RedisStreamConsumers(redis, List.of(subscription),
				FAST.withReclaim(FAST.reclaim().withBackoffMultiplier(1)));
		var doubling = new RedisStreamConsumers(redis, List.of(subscription), FAST);
		redis.opsForStream().createGroup(stream, ReadOffset.from("0"), "g");
		add(redis, stream, "n", "delivered three times");
		readAsGoneConsumer(redis, stream);
		deliverAgainToGoneConsumer(redis, stream);
		deliverAgainToGoneConsumer(redis, stream);
		sleep(700);

		doubling.reclaim(subscription, Duration.ofMillis(500));
		var whenDoubling = List.copyOf(handled);
		constant.reclaim(subscription, Duration.ofMillis(500));

		assertThat(whenDoubling).isEmpty();
		assertThat(handled).containsExactly("delivered three times");
		factory.destroy();
	}

	@Test
	void givesUpOnAnEntryWithoutWaitingLongerFirst() {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var exhausted = new ArrayList<String>();
		var subscription = new RedisStreamSubscription(stream, "g", "c1", entry -> {})
				.withExhaustedHandler(given -> exhausted.add(given.entry().getValue().get("n")));
		var consumers = new RedisStreamConsumers(redis, List.of(subscription), threeDeliveries());
		redis.opsForStream().createGroup(stream, ReadOffset.from("0"), "g");
		add(redis, stream, "n", "delivered three times");
		readAsGoneConsumer(redis, stream);
		deliverAgainToGoneConsumer(redis, stream);
		deliverAgainToGoneConsumer(redis, stream);
		sleep(700);

		consumers.reclaim(subscription, Duration.ofMillis(500));

		assertThat(exhausted).containsExactly("delivered three times");
		factory.destroy();
	}

	@Test
	void rejectsABackoffThatWouldShrinkTheWait() {
		assertThatThrownBy(() -> new RedisStreamsProperties.ReclaimSettings(Duration.ofSeconds(30),
				Duration.ofSeconds(30), 100, 10, 0.5, Duration.ofMinutes(10)))
				.isInstanceOf(IllegalArgumentException.class)
				.hasMessageContaining("backoff-multiplier");
	}

	@Test
	void refusesToStartWhenOnlySomeGroupsOfAStreamDeleteWhatTheyAcknowledged() {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var consumers = new RedisStreamConsumers(redis,
				List.of(new RedisStreamSubscription(stream, "g1", "c1", entry -> {})
						.withAcknowledgeMode(AcknowledgeMode.ACKNOWLEDGE_AND_DELETE),
						new RedisStreamSubscription(stream, "g2", "c1", entry -> {})), FAST);

		assertThatThrownBy(consumers::start).isInstanceOf(IllegalStateException.class)
				.hasMessageContaining(stream)
				.hasMessageContaining("ACKNOWLEDGE_AND_DELETE");
		assertThat(consumers.isRunning()).isFalse();
		assertThat(redis.hasKey(stream)).isFalse();
		factory.destroy();
	}

	@Test
	void startsWhenAGroupThatDeletesSharesAStreamWithOneThatAcknowledgesItself() {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var consumers = new RedisStreamConsumers(redis,
				List.of(new RedisStreamSubscription(stream, "g1", "c1", entry -> {})
						.withAcknowledgeMode(AcknowledgeMode.ACKNOWLEDGE_AND_DELETE),
						new RedisStreamSubscription(stream, "g2", "c1", entry -> {})
								.withAcknowledgeMode(AcknowledgeMode.MANUAL)), FAST);

		consumers.start();

		assertThat(consumers.isRunning()).isTrue();
		consumers.stop();
		factory.destroy();
	}

	@Test
	@ExtendWith(OutputCaptureExtension.class)
	void letsStreamsDifferInModeAndShareAGroupName(CapturedOutput output) {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var consumers = new RedisStreamConsumers(redis,
				List.of(new RedisStreamSubscription("s-" + UUID.randomUUID(), "g", "c1", entry -> {})
						.withAcknowledgeMode(AcknowledgeMode.ACKNOWLEDGE_AND_DELETE),
						new RedisStreamSubscription("s-" + UUID.randomUUID(), "g", "c1", entry -> {})), FAST);

		consumers.start();
		consumers.stop();

		assertThat(output).doesNotContain("subscriptions. Each entry goes to only one of them");
		factory.destroy();
	}

	@Test
	void rejectsSettingsThatWouldStopDeliveries() {
		var consumer = RedisStreamsProperties.defaults().consumer();
		var reclaim = RedisStreamsProperties.defaults().reclaim();

		assertThatThrownBy(() -> consumer.withBatchSize(0)).hasMessageContaining("consumer.batch-size");
		assertThatThrownBy(() -> consumer.withPollTimeout(Duration.ZERO)).hasMessageContaining("consumer.poll-timeout");
		assertThatThrownBy(() -> consumer.withRetryDelay(Duration.ofSeconds(-1))).hasMessageContaining("retry-delay");
		assertThatThrownBy(() -> reclaim.withBatchSize(0)).hasMessageContaining("reclaim.batch-size");
		assertThatThrownBy(() -> reclaim.withInterval(Duration.ZERO)).hasMessageContaining("reclaim.interval");
		assertThatThrownBy(() -> reclaim.withAbandonedAfter(Duration.ZERO)).hasMessageContaining("abandoned-after");
		assertThatThrownBy(() -> reclaim.withMaxDeliveries(0)).hasMessageContaining("max-deliveries");
		assertThatThrownBy(() -> new RedisStreamSubscription("s", "g", " ", entry -> {}))
				.hasMessageContaining("consumer name");
	}

	@Test
	@ExtendWith(OutputCaptureExtension.class)
	void warnsWhenSeveralSubscriptionsShareAGroup(CapturedOutput output) {
		var factory = RedisContainer.connectionFactory();
		var redis = RedisContainer.template(factory);
		var stream = "s-" + UUID.randomUUID();
		var consumers = new RedisStreamConsumers(redis,
				List.of(new RedisStreamSubscription(stream, "g", "c1", entry -> {}),
						new RedisStreamSubscription(stream, "g", "c2", entry -> {})), FAST);

		consumers.start();
		consumers.stop();

		assertThat(output).contains("Group g of stream " + stream + " has 2 subscriptions");
		factory.destroy();
	}

	private static List<String> consumerNames(StringRedisTemplate redis, String stream, String group) {
		return redis.opsForStream().consumers(stream, group).stream().map(consumer -> consumer.consumerName()).toList();
	}

	private static void sleep(long millis) {
		try {
			Thread.sleep(millis);
		}
		catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	private static RedisStreamsProperties threeDeliveries() {
		return new RedisStreamsProperties(READ_FAST,
				new RedisStreamsProperties.ReclaimSettings(Duration.ofHours(1), Duration.ofSeconds(30), 100, 3, 2, Duration.ofMinutes(10)));
	}

	private static long pending(StringRedisTemplate redis, String stream, String group) {
		return redis.opsForStream().pending(stream, group).getTotalPendingMessages();
	}

	private static long readGroupCalls(StringRedisTemplate redis) {
		var stats = redis.execute((org.springframework.data.redis.core.RedisCallback<java.util.Properties>) connection ->
				connection.serverCommands().info("commandstats"));
		var line = stats.getProperty("cmdstat_xreadgroup", "calls=0,");
		return Long.parseLong(line.substring("calls=".length(), line.indexOf(',')));
	}

	private static long connectionsOpened(StringRedisTemplate redis) {
		var stats = redis.execute((org.springframework.data.redis.core.RedisCallback<java.util.Properties>) connection ->
				connection.serverCommands().info("stats"));
		return Long.parseLong(stats.getProperty("total_connections_received"));
	}

	private static void deliverAgainToGoneConsumer(StringRedisTemplate redis, String stream) {
		var id = redis.opsForStream().pending(stream, "g", Range.unbounded(), 1).get(0).getId();
		redis.<String, String> opsForStream().claim(stream, "g", "gone", Duration.ZERO, id);
	}

	private static void readAsGoneConsumer(StringRedisTemplate redis, String stream) {
		redis.<String, String> opsForStream().read(Consumer.from("g", "gone"),
				StreamOffset.create(stream, ReadOffset.lastConsumed()));
	}

	private static void add(StringRedisTemplate redis, String stream, String field, String value) {
		redis.opsForStream().add(StreamRecords.newRecord().in(stream).ofMap(Map.of(field, value)));
	}
}
