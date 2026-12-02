package io.github.m_a_king.redis.streams;

import org.springframework.data.redis.connection.stream.MapRecord;

/**
 * Decides what becomes of an entry that was delivered as often as allowed and never acknowledged, for example by
 * recording the failure or copying the entry to another stream.
 * <p>
 * The entry is taken off the pending list when this returns normally. When it throws, it is called again after
 * {@code redis-streams.reclaim.abandoned-after}. Like a listener it must tolerate the same entry more than once, as the
 * instance can stop between the two.
 */
@FunctionalInterface
public interface ExhaustedEntryHandler {

	void handle(MapRecord<String, String, String> entry);
}
