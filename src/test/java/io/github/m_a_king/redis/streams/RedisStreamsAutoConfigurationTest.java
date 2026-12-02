package io.github.m_a_king.redis.streams;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.data.redis.autoconfigure.DataRedisAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

class RedisStreamsAutoConfigurationTest {

	private final ApplicationContextRunner runner = new ApplicationContextRunner()
			.withConfiguration(AutoConfigurations.of(DataRedisAutoConfiguration.class, RedisStreamsAutoConfiguration.class))
			.withPropertyValues("spring.data.redis.host=" + RedisContainer.REDIS.getHost(),
					"spring.data.redis.port=" + RedisContainer.REDIS.getMappedPort(6379));

	@Test
	void startsConsumersOnlyWhenASubscriptionIsDeclared() {
		runner.run(context -> assertThat(context).doesNotHaveBean(RedisStreamConsumers.class));
		runner.withBean(RedisStreamSubscription.class,
				() -> new RedisStreamSubscription("s-" + UUID.randomUUID(), "g", "c1", entry -> {}))
				.run(context -> assertThat(context).hasSingleBean(RedisStreamConsumers.class));
	}
}
