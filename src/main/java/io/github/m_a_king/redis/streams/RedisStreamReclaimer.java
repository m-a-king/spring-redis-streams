package io.github.m_a_king.redis.streams;

import java.time.Duration;
import java.util.List;
import java.util.function.BooleanSupplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.PendingMessage;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.core.StringRedisTemplate;

import io.github.m_a_king.redis.streams.RedisStreamsProperties.ReclaimSettings;

/**
 * Takes over pending entries whose consumer stopped acknowledging them and hands them to the subscription's listener,
 * or gives up on those delivered too often.
 */
class RedisStreamReclaimer {

	private static final Logger log = LoggerFactory.getLogger(RedisStreamReclaimer.class);

	private final StringRedisTemplate redis;
	private final RedisStreamEntryHandler entryHandler;
	private final ReclaimSettings settings;

	RedisStreamReclaimer(StringRedisTemplate redis, RedisStreamEntryHandler entryHandler, ReclaimSettings settings) {
		this.redis = redis;
		this.entryHandler = entryHandler;
		this.settings = settings;
	}

	void reclaim(ActiveSubscription active, Duration abandonedAfter, BooleanSupplier stopped) {
		var subscription = active.subscription();
		Range<String> range = Range.unbounded();
		List<PendingMessage> page;
		do {
			page = redis.opsForStream()
					.pending(subscription.stream(), subscription.group(), range, settings.batchSize(), abandonedAfter)
					.toList();
			for (var pending : page) {
				if (stopped.getAsBoolean()) {
					return;
				}
				takeOver(active, pending, abandonedAfter);
			}
			if (!page.isEmpty()) {
				range = Range.rightUnbounded(Range.Bound.inclusive(following(page.get(page.size() - 1).getId())));
			}
		}
		while (!page.isEmpty() && page.size() == settings.batchSize());
	}

	// Spring Data Redis treats an exclusive bound of XPENDING as inclusive, so the next id is spelled out.
	private static String following(RecordId id) {
		return id.getTimestamp() + "-" + (id.getSequence() + 1);
	}

	// One at a time and right before handling it: claiming counts as a delivery and restarts the idle time, so entries
	// claimed together would be counted as delivered, or taken by another instance, while still waiting for their turn.
	private void takeOver(ActiveSubscription active, PendingMessage pending, Duration abandonedAfter) {
		var subscription = active.subscription();
		var due = dueAfter(abandonedAfter, pending.getTotalDeliveryCount());
		if (active.isUnfinished(pending.getId()) || pending.getElapsedTimeSinceLastDelivery().compareTo(due) < 0) {
			return;
		}
		redis.<String, String> opsForStream()
				.claim(subscription.stream(), subscription.group(), subscription.consumer(), due, pending.getId())
				.forEach(entry -> handle(active, entry, pending.getTotalDeliveryCount()));
	}

	// Redis cannot tell an entry whose listener threw from one whose instance is gone, so both wait longer the more
	// often the entry was delivered. An entry that is given up on has nothing to wait for.
	private Duration dueAfter(Duration abandonedAfter, long deliveries) {
		if (deliveries >= settings.maxDeliveries()) {
			return abandonedAfter;
		}
		var shortest = millis(abandonedAfter);
		var grown = shortest * Math.pow(settings.backoffMultiplier(), Math.max(deliveries - 1, 0));
		return Duration.ofMillis((long) Math.max(Math.min(grown, millis(settings.maxBackoff())), shortest));
	}

	// Not Duration.toMillis(), which throws for a duration too long to count in milliseconds.
	private static double millis(Duration duration) {
		return duration.getSeconds() * 1000.0 + duration.getNano() / 1_000_000.0;
	}

	// One failing entry must not keep the others from being handled; it stays pending for the next scan.
	private void handle(ActiveSubscription active, MapRecord<String, String, String> entry, long deliveries) {
		active.begin(List.of(entry.getId()));
		try {
			if (deliveries < settings.maxDeliveries()) {
				entryHandler.handle(active.subscription(), entry);
			}
			else {
				entryHandler.giveUp(active.subscription(), entry, deliveries);
			}
		}
		catch (Throwable e) {
			log.warn("Could not handle taken-over entry {} of stream {}", entry.getId(), entry.getStream(), e);
		}
		finally {
			active.finish(List.of(entry.getId()));
		}
	}
}
