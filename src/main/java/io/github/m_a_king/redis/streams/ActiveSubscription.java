package io.github.m_a_king.redis.streams;

import java.time.Duration;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.RedisStreamCommands.XClaimOptions;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.serializer.RedisSerializer;

/**
 * A subscription from start to stop, with the entries this instance read for it and did not finish yet. They include
 * those waiting for the ones before them.
 * <p>
 * Redis only knows how long ago an entry was delivered, so a slow entry looks like an abandoned one. Renewing restarts
 * that time while this instance is alive.
 */
class ActiveSubscription {

	private static final Logger log = LoggerFactory.getLogger(ActiveSubscription.class);

	private final RedisStreamSubscription subscription;
	private final Set<RecordId> unfinished = ConcurrentHashMap.newKeySet();
	private final AtomicBoolean scanning = new AtomicBoolean();

	ActiveSubscription(RedisStreamSubscription subscription) {
		this.subscription = subscription;
	}

	RedisStreamSubscription subscription() {
		return subscription;
	}

	void begin(Collection<RecordId> ids) {
		unfinished.addAll(ids);
	}

	void finish(Collection<RecordId> ids) {
		ids.forEach(unfinished::remove);
	}

	boolean isUnfinished(RecordId id) {
		return unfinished.contains(id);
	}

	boolean beginScan() {
		return scanning.compareAndSet(false, true);
	}

	void finishScan() {
		scanning.set(false);
	}

	private boolean isInStream(StringRedisTemplate redis, RecordId id) {
		var entries = redis.opsForStream().range(subscription.stream(), Range.just(id.getValue()));
		return entries != null && !entries.isEmpty();
	}

	// Claiming from itself is how the idle time is restarted. Asking for the ids only keeps it from counting as a
	// delivery. An id that does not come back is no longer pending. Either another instance finished the entry, or it was
	// trimmed or deleted before anyone did: then this instance holds the only copy and must still handle it.
	void renew(StringRedisTemplate redis) {
		var ids = List.copyOf(unfinished);
		if (ids.isEmpty()) {
			return;
		}
		try {
			@SuppressWarnings("unchecked")
			var key = ((RedisSerializer<String>) redis.getKeySerializer()).serialize(subscription.stream());
			var renewed = redis.execute((RedisCallback<List<RecordId>>) connection -> connection.streamCommands()
					.xClaimJustId(key, subscription.group(), subscription.consumer(),
							XClaimOptions.minIdle(Duration.ZERO).ids(ids.toArray(RecordId[]::new))));
			if (renewed != null) {
				var gone = new HashSet<>(ids);
				renewed.forEach(gone::remove);
				gone.removeIf(id -> !isInStream(redis, id));
				finish(gone);
			}
		}
		// Anything that escaped would end the schedule calling this.
		catch (Throwable e) {
			log.warn("Could not renew {} entries of stream {}, another instance may take them over: {}", ids.size(),
					subscription.stream(), NestedExceptionUtils.getMostSpecificCause(e).getMessage());
		}
	}
}
