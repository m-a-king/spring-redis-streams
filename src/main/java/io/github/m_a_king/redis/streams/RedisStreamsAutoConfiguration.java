package io.github.m_a_king.redis.streams;

import java.util.List;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.stream.StreamMessageListenerContainer;

/**
 * Starts consumers for {@link RedisStreamSubscription} beans.
 */
@AutoConfiguration(afterName = "org.springframework.boot.data.redis.autoconfigure.DataRedisAutoConfiguration")
@ConditionalOnClass(StreamMessageListenerContainer.class)
@EnableConfigurationProperties(RedisStreamsProperties.class)
public class RedisStreamsAutoConfiguration {

	@Bean
	@ConditionalOnBean({ RedisConnectionFactory.class, StringRedisTemplate.class, RedisStreamSubscription.class })
	@ConditionalOnMissingBean
	RedisStreamConsumers redisStreamConsumers(RedisConnectionFactory connectionFactory, StringRedisTemplate redis,
			List<RedisStreamSubscription> subscriptions, RedisStreamsProperties properties) {
		return new RedisStreamConsumers(connectionFactory, redis, subscriptions, properties);
	}
}
