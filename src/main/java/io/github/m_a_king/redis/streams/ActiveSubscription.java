package io.github.m_a_king.redis.streams;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A subscription from start to stop.
 */
class ActiveSubscription {

	private final RedisStreamSubscription subscription;
	private final AtomicBoolean scanning = new AtomicBoolean();

	ActiveSubscription(RedisStreamSubscription subscription) {
		this.subscription = subscription;
	}

	RedisStreamSubscription subscription() {
		return subscription;
	}

	boolean beginScan() {
		return scanning.compareAndSet(false, true);
	}

	void finishScan() {
		scanning.set(false);
	}
}
