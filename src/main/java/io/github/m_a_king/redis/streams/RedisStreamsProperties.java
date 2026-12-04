package io.github.m_a_king.redis.streams;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * @param consumer reading of subscribed streams
 * @param reclaim taking over entries other consumers abandoned
 */
@ConfigurationProperties("redis-streams")
public record RedisStreamsProperties(@DefaultValue ConsumerSettings consumer, @DefaultValue ReclaimSettings reclaim) {

	/**
	 * @param pollTimeout how long one read blocks; keep it below the Redis command timeout or every idle read fails
	 * @param batchSize most entries one read returns; shutdown waits for the whole batch, so keep it small
	 * @param retryDelay pause after a failed read or a listener exception before reading again
	 * @param stopTimeout how long shutdown waits for entries already being handled
	 */
	public record ConsumerSettings(@DefaultValue("1s") Duration pollTimeout, @DefaultValue("10") int batchSize,
			@DefaultValue("1s") Duration retryDelay, @DefaultValue("10s") Duration stopTimeout) {
	}

	/**
	 * @param interval pause between scans for abandoned entries
	 * @param abandonedAfter how long after an instance failed, or stopped working on, an entry it is delivered again. An
	 * instance renews the entries it still works on three times within this time
	 * @param batchSize how many abandoned entries a scan looks up at once; it goes on until it saw all of them
	 * @param maxDeliveries how often an entry is delivered in total, the first read included. Instances scanning at the
	 * same moment can exceed it slightly. Reading counts as a delivery
	 * even when the instance stops before its listener runs, so a very low value gives up on entries that were never tried
	 */
	public record ReclaimSettings(@DefaultValue("30s") Duration interval, @DefaultValue("30s") Duration abandonedAfter,
			@DefaultValue("100") long batchSize, @DefaultValue("10") long maxDeliveries) {
	}
}
