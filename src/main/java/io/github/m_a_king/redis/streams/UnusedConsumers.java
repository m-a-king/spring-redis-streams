package io.github.m_a_king.redis.streams;

import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.data.redis.connection.ReturnType;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.serializer.RedisSerializer;

/**
 * Removes consumer names nobody uses anymore. Redis never does, and every instance brings a new one.
 */
class UnusedConsumers {

	private static final Logger log = LoggerFactory.getLogger(UnusedConsumers.class);

	// Removing a consumer also drops its pending entries, so checking and removing must not be two steps.
	private static final String REMOVE_WITHOUT_PENDING = """
			if #redis.call('XPENDING', KEYS[1], ARGV[1], '-', '+', 1, ARGV[2]) > 0 then
				return 0
			end
			redis.call('XGROUP', 'DELCONSUMER', KEYS[1], ARGV[1], ARGV[2])
			return 1
			""";

	private final StringRedisTemplate redis;

	UnusedConsumers(StringRedisTemplate redis) {
		this.redis = redis;
	}

	/**
	 * Removes the consumer of this instance.
	 *
	 * @param beforeAsking runs once the removal is about to be sent to Redis
	 */
	void removeOwn(RedisStreamSubscription subscription, Runnable beforeAsking) {
		attempt(subscription, () -> remove(subscription, subscription.consumer(), beforeAsking));
	}

	/**
	 * Removes what instances left behind that did not stop in an orderly way. A running one reads all the time, and if
	 * its name is removed nevertheless, Redis creates it again on the next read.
	 */
	void removeIdle(RedisStreamSubscription subscription, Duration idle) {
		attempt(subscription, () -> redis.opsForStream()
				.consumers(subscription.stream(), subscription.group())
				.stream()
				.filter(consumer -> consumer.pendingCount() == 0 && consumer.idleTime().compareTo(idle) >= 0)
				.forEach(consumer -> remove(subscription, consumer.consumerName(), () -> {})));
	}

	// Not execute(RedisScript): its first call generates a proxy class of every connection method, which took seconds
	// on a machine short of CPU, and it cannot tell when the command goes out.
	@SuppressWarnings("unchecked")
	private void remove(RedisStreamSubscription subscription, String consumer, Runnable beforeAsking) {
		var key = ((RedisSerializer<String>) redis.getKeySerializer()).serialize(subscription.stream());
		var strings = redis.getStringSerializer();
		redis.execute((RedisCallback<Long>) connection -> {
			beforeAsking.run();
			return connection.scriptingCommands()
					.eval(strings.serialize(REMOVE_WITHOUT_PENDING), ReturnType.INTEGER, 1, key,
							strings.serialize(subscription.group()), strings.serialize(consumer));
		}, true);
	}

	// Housekeeping: a user that may not run scripts or inspect the group can still consume.
	private static void attempt(RedisStreamSubscription subscription, Runnable removal) {
		try {
			removal.run();
		}
		catch (RuntimeException e) {
			log.warn("Could not remove unused consumers of group {} of stream {}: {}", subscription.group(),
					subscription.stream(), NestedExceptionUtils.getMostSpecificCause(e).getMessage());
		}
	}
}
