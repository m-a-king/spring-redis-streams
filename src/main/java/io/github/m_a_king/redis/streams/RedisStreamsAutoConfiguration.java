package io.github.m_a_king.redis.streams;

import java.util.stream.Stream;

import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnSingleCandidate;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.stream.StreamMessageListenerContainer;

/**
 * Starts consumers for {@link RedisStreamSubscription} beans and {@link RedisStreamListener} methods.
 * <p>
 * Uses the only or the primary Redis connection. For another one an application creates its own
 * {@link RedisStreamConsumers}, whose subscriptions must not be beans themselves or they would be started here as well.
 */
@AutoConfiguration(afterName = "org.springframework.boot.data.redis.autoconfigure.DataRedisAutoConfiguration")
@ConditionalOnClass(StreamMessageListenerContainer.class)
@EnableConfigurationProperties(RedisStreamsProperties.class)
public class RedisStreamsAutoConfiguration {

	// Qualified so that a RedisStreamConsumers bean of the application is never mistaken for this one.
	static final String CONSUMERS_BEAN = "io.github.m_a_king.redis.streams.consumers";

	@Bean
	RedisStreamListenerMethods redisStreamListenerMethods(ConfigurableListableBeanFactory beanFactory) {
		return new RedisStreamListenerMethods(beanFactory);
	}

	@Configuration(proxyBeanMethods = false)
	@ConditionalOnSingleCandidate(RedisConnectionFactory.class)
	static class ConnectionConfiguration {

		// Subscriptions come from this context only, so a child context does not start those of its parent again.
		@Bean(CONSUMERS_BEAN)
		@ConditionalOnSingleCandidate(StringRedisTemplate.class)
		RedisStreamConsumers redisStreamConsumers(RedisConnectionFactory connectionFactory, StringRedisTemplate redis,
				ConfigurableListableBeanFactory beanFactory, RedisStreamListenerMethods listeners,
				RedisStreamsProperties properties) {
			return new RedisStreamConsumers(connectionFactory, redis,
					() -> Stream.concat(beanFactory.getBeansOfType(RedisStreamSubscription.class).values().stream(),
							listeners.subscriptions().stream()).toList(),
					properties);
		}
	}
}
