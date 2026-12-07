package io.github.m_a_king.redis.streams;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.aopalliance.intercept.MethodInterceptor;
import org.junit.jupiter.api.Test;
import org.springframework.aop.framework.autoproxy.BeanNameAutoProxyCreator;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.data.redis.autoconfigure.DataRedisAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.StringRedisTemplate;

class RedisStreamListenerTest {

	private final String stream = "s-" + UUID.randomUUID();

	private final ApplicationContextRunner runner = new ApplicationContextRunner()
			.withConfiguration(AutoConfigurations.of(DataRedisAutoConfiguration.class, RedisStreamsAutoConfiguration.class))
			.withPropertyValues("spring.data.redis.host=" + RedisContainer.REDIS.getHost(),
					"spring.data.redis.port=" + RedisContainer.REDIS.getMappedPort(6379),
					"redis-streams.reclaim.interval=200ms", "redis-streams.reclaim.abandoned-after=200ms",
					"redis-streams.reclaim.max-deliveries=2", "redis-streams.consumer.retry-delay=50ms",
					"test.stream=" + stream);

	static class FieldsListener {

		final BlockingQueue<Map<String, String>> received = new LinkedBlockingQueue<>();

		@RedisStreamListener(stream = "${test.stream}", group = "fields")
		void on(Map<String, String> fields) {
			received.add(fields);
		}
	}

	static class EntryListener {

		final BlockingQueue<MapRecord<String, String, String>> received = new LinkedBlockingQueue<>();

		@RedisStreamListener(stream = "${test.stream}", group = "entries", consumer = "c1",
				acknowledgeMode = AcknowledgeMode.MANUAL)
		void on(MapRecord<String, String, String> entry) {
			received.add(entry);
		}
	}

	static class FailingListener {

		@RedisStreamListener(stream = "${test.stream}", group = "failing", exhaustedHandler = "failures")
		void on(Map<String, String> fields) {
			throw new IllegalStateException("always fails");
		}
	}

	static class WrongArgumentListener {

		@RedisStreamListener(stream = "${test.stream}", group = "wrong")
		void on(String body) {
		}
	}

	@Test
	void passesTheFieldsOfAnEntryToAMapArgumentAndAcknowledgesIt() {
		runner.withBean(FieldsListener.class).run(context -> {
			add(context.getBean(StringRedisTemplate.class));

			assertThat(context.getBean(FieldsListener.class).received.poll(5, TimeUnit.SECONDS)).containsEntry("n", "1");
			context.getBean(RedisStreamConsumers.class).stop();
			assertThat(context.getBean(StringRedisTemplate.class).opsForStream().pending(stream, "fields")
					.getTotalPendingMessages()).isZero();
		});
	}

	@Test
	void passesTheWholeEntryAndAppliesTheAttributesOfTheAnnotation() {
		runner.withBean(EntryListener.class).withPropertyValues("redis-streams.reclaim.interval=1h").run(context -> {
			add(context.getBean(StringRedisTemplate.class));

			var entry = context.getBean(EntryListener.class).received.poll(5, TimeUnit.SECONDS);
			context.getBean(RedisStreamConsumers.class).stop();
			assertThat(entry).isNotNull();
			assertThat(entry.getStream()).isEqualTo(stream);
			assertThat(context.getBean(StringRedisTemplate.class).opsForStream().pending(stream, "entries")
					.getPendingMessagesPerConsumer()).containsExactly(Map.entry("c1", 1L));
		});
	}

	@Test
	void sendsAnExhaustedEntryToTheNamedHandlerBean() {
		BlockingQueue<String> exhausted = new LinkedBlockingQueue<>();
		runner.withBean(FailingListener.class)
				.withBean("failures", ExhaustedEntryHandler.class, () -> given -> exhausted.add(given.entry().getValue().get("n")))
				.run(context -> {
					add(context.getBean(StringRedisTemplate.class));

					assertThat(exhausted.poll(10, TimeUnit.SECONDS)).isEqualTo("1");
					context.getBean(RedisStreamConsumers.class).stop();
					assertThat(context.getBean(StringRedisTemplate.class).opsForStream().pending(stream, "failing")
							.getTotalPendingMessages()).isZero();
				});
	}

	@Test
	void callsTheMethodThroughTheProxyOfTheBean() {
		BlockingQueue<String> intercepted = new LinkedBlockingQueue<>();
		runner.withBean("listener", FieldsListener.class)
				.withBean("interceptor", MethodInterceptor.class, () -> invocation -> {
					intercepted.add(invocation.getMethod().getName());
					return invocation.proceed();
				})
				.withBean(BeanNameAutoProxyCreator.class, () -> {
					var creator = new BeanNameAutoProxyCreator();
					creator.setBeanNames("listener");
					creator.setInterceptorNames("interceptor");
					creator.setProxyTargetClass(true);
					return creator;
				})
				.run(context -> {
					add(context.getBean(StringRedisTemplate.class));

					assertThat(intercepted.poll(5, TimeUnit.SECONDS)).isEqualTo("on");
				});
	}

	@Test
	void failsTheStartupWhenTheArgumentIsNotSupported() {
		runner.withBean(WrongArgumentListener.class).run(context -> assertThat(context).getFailure()
				.hasMessageContaining("must take one argument"));
	}

	@Test
	void subscribesOnceForAPrototypeBean() {
		runner.withBean(FieldsListener.class, FieldsListener::new, definition -> definition.setScope("prototype")).run(context -> {
			context.getBean(FieldsListener.class);
			context.getBean(FieldsListener.class);

			assertThat(context.getBean(RedisStreamListenerMethods.class).subscriptions()).hasSize(1);
		});
	}

	@Test
	void subscribesOnceForTheSameBeanUnderTwoNames() {
		var listener = new FieldsListener();
		runner.withBean("first", FieldsListener.class, () -> listener)
				.withBean("second", FieldsListener.class, () -> listener)
				.run(context -> assertThat(context.getBean(RedisStreamListenerMethods.class).subscriptions()).hasSize(1));
	}

	@Test
	void subscribesForALazyBean() {
		runner.withBean(FieldsListener.class, FieldsListener::new, definition -> definition.setLazyInit(true)).run(context -> assertThat(
				context.getBean(RedisStreamListenerMethods.class).subscriptions()).hasSize(1));
	}

	@Test
	void failsTheStartupWhenNoRedisConnectionCanRunTheListener() {
		new ApplicationContextRunner().withConfiguration(AutoConfigurations.of(RedisStreamsAutoConfiguration.class))
				.withPropertyValues("test.stream=" + stream)
				.withBean(FieldsListener.class)
				.run(context -> assertThat(context).getFailure().hasMessageContaining("nothing to run them"));
	}

	@Test
	void failsTheStartupWhenOnlyConsumersOfTheApplicationExist() {
		runner.withBean(FieldsListener.class)
				.withBean("other", LettuceConnectionFactory.class, RedisContainer::connectionFactory)
				.withBean("another", LettuceConnectionFactory.class, RedisContainer::connectionFactory)
				.withBean("redisStreamConsumers", Object.class, Object::new)
				.run(context -> assertThat(context).getFailure().hasMessageContaining("nothing to run them"));
	}

	@Test
	void failsTheStartupWhenTheExhaustedHandlerDoesNotExist() {
		runner.withBean(FailingListener.class).run(context -> assertThat(context).getFailure()
				.hasMessageContaining("failures"));
	}

	private void add(StringRedisTemplate redis) {
		redis.opsForStream().add(StreamRecords.newRecord().in(stream).ofMap(Map.of("n", "1")));
	}
}
