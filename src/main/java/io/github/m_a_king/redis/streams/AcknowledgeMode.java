package io.github.m_a_king.redis.streams;

/**
 * What happens to an entry once the listener returned normally. An entry whose listener threw is not acknowledged
 * until it used up its deliveries.
 */
public enum AcknowledgeMode {

	/**
	 * Acknowledge the entry and leave it in the stream.
	 */
	ACKNOWLEDGE,

	/**
	 * Acknowledge the entry and delete it from the stream if no other consumer group still has to acknowledge it. With
	 * several groups all of them need this mode: the last one to acknowledge is the one that deletes, and an entry that
	 * a group using {@link #ACKNOWLEDGE} acknowledges last stays in the stream forever. Subscriptions of one application
	 * mixing the two for the same stream are rejected at startup; groups of other applications cannot be checked. Needs
	 * Redis 8.2 or later, which is checked at startup.
	 */
	ACKNOWLEDGE_AND_DELETE,

	/**
	 * Leave acknowledging to the listener, before it returns. An entry that is still pending afterwards counts as failed and
	 * is delivered again.
	 */
	MANUAL
}
