package io.github.m_a_king.redis.streams;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Subscribes a bean method to a stream, like a {@link RedisStreamSubscription} bean would.
 * <p>
 * A {@code @Bean} method creating such a bean must declare the class with the annotation as its return type, not an
 * interface of it.
 * <p>
 * The method takes one argument: the fields as {@code Map<String, String>}, or the whole entry as
 * {@code MapRecord<String, String, String>}. All attributes may contain {@code ${...}} placeholders except
 * {@link #acknowledgeMode()}.
 */
@Documented
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface RedisStreamListener {

	/**
	 * The stream key.
	 */
	String stream();

	/**
	 * The consumer group. Every application needs its own. Created at startup if absent, and then reads the stream from
	 * its beginning.
	 */
	String group();

	/**
	 * This instance's consumer name, unique per running instance. Generated when empty.
	 */
	String consumer() default "";

	/**
	 * What happens to an entry once the method returned normally.
	 */
	AcknowledgeMode acknowledgeMode() default AcknowledgeMode.ACKNOWLEDGE;

	/**
	 * Name of an {@link ExhaustedEntryHandler} bean receiving entries that used up their deliveries. When empty they
	 * are logged and acknowledged.
	 */
	String exhaustedHandler() default "";
}
