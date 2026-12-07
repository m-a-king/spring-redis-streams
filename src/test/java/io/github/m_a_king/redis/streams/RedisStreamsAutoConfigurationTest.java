package io.github.m_a_king.redis.streams;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.data.redis.autoconfigure.DataRedisAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;

class RedisStreamsAutoConfigurationTest {

	private final ApplicationContextRunner runner = new ApplicationContextRunner()
			.withConfiguration(AutoConfigurations.of(DataRedisAutoConfiguration.class, RedisStreamsAutoConfiguration.class))
			.withPropertyValues("spring.data.redis.host=" + RedisContainer.REDIS.getHost(),
					"spring.data.redis.port=" + RedisContainer.REDIS.getMappedPort(6379));

	@Test
	void startsConsumersOnlyWhenASubscriptionIsDeclared() {
		runner.run(context -> assertThat(context.getBean(RedisStreamConsumers.class).isRunning()).isFalse());
		runner.withBean(RedisStreamSubscription.class,
				() -> new RedisStreamSubscription("s-" + UUID.randomUUID(), "g", "c1", entry -> {}))
				.run(context -> assertThat(context.getBean(RedisStreamConsumers.class).isRunning()).isTrue());
	}

	@Test
	void leavesAnApplicationWithSeveralConnectionsAlone() {
		runner.withBean("other", LettuceConnectionFactory.class, RedisContainer::connectionFactory)
				.withBean("another", LettuceConnectionFactory.class, RedisContainer::connectionFactory)
				.run(context -> assertThat(context).hasNotFailed().doesNotHaveBean(RedisStreamConsumers.class));
	}

	@Test
	void worksNextToConsumersOfTheApplication() {
		runner.withBean("redisStreamConsumers", RedisStreamConsumers.class,
				() -> {
					var factory = RedisContainer.connectionFactory();
					return new RedisStreamConsumers(RedisContainer.template(factory), List.of(),
							new RedisStreamsProperties(
									new RedisStreamsProperties.ConsumerSettings(Duration.ofSeconds(1), 10, Duration.ofSeconds(1),
											Duration.ofSeconds(1)),
									new RedisStreamsProperties.ReclaimSettings(Duration.ofSeconds(30), Duration.ofSeconds(30), 100, 10, 2, Duration.ofMinutes(10))));
				})
				.run(context -> assertThat(context).hasNotFailed().getBeans(RedisStreamConsumers.class).hasSize(2));
	}
}
