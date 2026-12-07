package io.github.m_a_king.redis.streams;

import org.springframework.data.redis.connection.stream.MapRecord;

/**
 * An entry that was delivered as often as allowed and never acknowledged. Created by this library only; later versions
 * may add components.
 *
 * @param entry the entry, with the stream it is in
 * @param group the consumer group that gives up on it; other groups of the stream are not affected
 * @param deliveries how often it was delivered to that group
 */
public record ExhaustedEntry(MapRecord<String, String, String> entry, String group, long deliveries) {
}
