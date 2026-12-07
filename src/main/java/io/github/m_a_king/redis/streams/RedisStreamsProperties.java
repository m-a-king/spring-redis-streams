package io.github.m_a_king.redis.streams;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Settings of the consumers. In code, start from {@link #defaults()} and change what differs with the {@code with...}
 * methods: the canonical constructors grow when a later version adds a setting.
 *
 * @param consumer reading of subscribed streams
 * @param reclaim taking over entries other consumers abandoned
 */
@ConfigurationProperties("redis-streams")
public record RedisStreamsProperties(@DefaultValue ConsumerSettings consumer, @DefaultValue ReclaimSettings reclaim) {

	/**
	 * The settings an application gets without configuring any.
	 */
	public static RedisStreamsProperties defaults() {
		return new RedisStreamsProperties(
				new ConsumerSettings(Duration.ofSeconds(1), 10, Duration.ofSeconds(1), Duration.ofSeconds(10)),
				new ReclaimSettings(Duration.ofSeconds(30), Duration.ofSeconds(30), 100, 10, 2, Duration.ofMinutes(10)));
	}

	public RedisStreamsProperties withConsumer(ConsumerSettings consumer) {
		return new RedisStreamsProperties(consumer, reclaim);
	}

	public RedisStreamsProperties withReclaim(ReclaimSettings reclaim) {
		return new RedisStreamsProperties(consumer, reclaim);
	}

	/**
	 * @param pollTimeout how long one read blocks; keep it below the Redis command timeout or every idle read fails
	 * @param batchSize most entries one read returns; shutdown waits for the whole batch, so keep it small
	 * @param retryDelay pause after a failed read or a listener exception before reading again
	 * @param stopTimeout how long shutdown waits for entries already being handled
	 */
	public record ConsumerSettings(@DefaultValue("1s") Duration pollTimeout, @DefaultValue("10") int batchSize,
			@DefaultValue("1s") Duration retryDelay, @DefaultValue("10s") Duration stopTimeout) {

		public ConsumerSettings {
			requirePositive("consumer.poll-timeout", pollTimeout);
			requirePositive("consumer.batch-size", batchSize);
			requirePositive("consumer.stop-timeout", stopTimeout);
			if (retryDelay.isNegative()) {
				throw new IllegalArgumentException("redis-streams.consumer.retry-delay must not be negative: " + retryDelay);
			}
		}

		public ConsumerSettings withPollTimeout(Duration pollTimeout) {
			return new ConsumerSettings(pollTimeout, batchSize, retryDelay, stopTimeout);
		}

		public ConsumerSettings withBatchSize(int batchSize) {
			return new ConsumerSettings(pollTimeout, batchSize, retryDelay, stopTimeout);
		}

		public ConsumerSettings withRetryDelay(Duration retryDelay) {
			return new ConsumerSettings(pollTimeout, batchSize, retryDelay, stopTimeout);
		}

		public ConsumerSettings withStopTimeout(Duration stopTimeout) {
			return new ConsumerSettings(pollTimeout, batchSize, retryDelay, stopTimeout);
		}
	}

	/**
	 * @param interval pause between scans for abandoned entries; a delivery is never earlier than the scan that finds it
	 * @param abandonedAfter how long after an instance failed, or stopped working on, an entry it is delivered again. An
	 * instance renews the entries it still works on three times within this time
	 * @param batchSize how many abandoned entries a scan looks up at once; it goes on until it saw all of them
	 * @param maxDeliveries how often an entry is delivered in total, the first read included. Instances scanning at the
	 * same moment can exceed it slightly. Reading counts as a delivery
	 * even when the instance stops before its listener runs, so a very low value gives up on entries that were never tried
	 * @param backoffMultiplier by how much the wait grows with every delivery an entry already had, starting from
	 * abandoned-after; 1 keeps it the same
	 * @param maxBackoff the longest wait before another delivery; never shorter than abandoned-after
	 */
	public record ReclaimSettings(@DefaultValue("30s") Duration interval, @DefaultValue("30s") Duration abandonedAfter,
			@DefaultValue("100") long batchSize, @DefaultValue("10") long maxDeliveries,
			@DefaultValue("2") double backoffMultiplier, @DefaultValue("10m") Duration maxBackoff) {

		public ReclaimSettings {
			requirePositive("reclaim.interval", interval);
			requirePositive("reclaim.abandoned-after", abandonedAfter);
			requirePositive("reclaim.batch-size", batchSize);
			requirePositive("reclaim.max-deliveries", maxDeliveries);
			requirePositive("reclaim.max-backoff", maxBackoff);
			if (!(backoffMultiplier >= 1)) {
				throw new IllegalArgumentException(
						"redis-streams.reclaim.backoff-multiplier must be 1 or more: " + backoffMultiplier);
			}
		}

		public ReclaimSettings withInterval(Duration interval) {
			return new ReclaimSettings(interval, abandonedAfter, batchSize, maxDeliveries, backoffMultiplier, maxBackoff);
		}

		public ReclaimSettings withAbandonedAfter(Duration abandonedAfter) {
			return new ReclaimSettings(interval, abandonedAfter, batchSize, maxDeliveries, backoffMultiplier, maxBackoff);
		}

		public ReclaimSettings withBatchSize(long batchSize) {
			return new ReclaimSettings(interval, abandonedAfter, batchSize, maxDeliveries, backoffMultiplier, maxBackoff);
		}

		public ReclaimSettings withMaxDeliveries(long maxDeliveries) {
			return new ReclaimSettings(interval, abandonedAfter, batchSize, maxDeliveries, backoffMultiplier, maxBackoff);
		}

		public ReclaimSettings withBackoffMultiplier(double backoffMultiplier) {
			return new ReclaimSettings(interval, abandonedAfter, batchSize, maxDeliveries, backoffMultiplier, maxBackoff);
		}

		public ReclaimSettings withMaxBackoff(Duration maxBackoff) {
			return new ReclaimSettings(interval, abandonedAfter, batchSize, maxDeliveries, backoffMultiplier, maxBackoff);
		}
	}

	private static void requirePositive(String property, Duration value) {
		if (value.isNegative() || value.isZero()) {
			throw new IllegalArgumentException("redis-streams." + property + " must be positive: " + value);
		}
	}

	private static void requirePositive(String property, long value) {
		if (value < 1) {
			throw new IllegalArgumentException("redis-streams." + property + " must be at least 1: " + value);
		}
	}
}
