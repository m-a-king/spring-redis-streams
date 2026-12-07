package io.github.m_a_king.redis.streams;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.aop.framework.autoproxy.AutoProxyUtils;
import org.springframework.aop.scope.ScopedObject;
import org.springframework.aop.scope.ScopedProxyUtils;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.core.MethodIntrospector;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.core.annotation.AnnotationUtils;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.stream.StreamListener;
import org.springframework.util.ReflectionUtils;

/**
 * Turns {@link RedisStreamListener} methods into subscriptions.
 * <p>
 * Looks at bean definitions once all singletons exist, like Spring does for {@code @EventListener}. Collecting from a
 * bean post-processor instead would see every instance of a prototype or scoped bean, miss lazy beans, and might get
 * hold of a bean before its proxy is complete.
 */
class RedisStreamListenerMethods implements SmartInitializingSingleton {

	private static final Logger log = LoggerFactory.getLogger(RedisStreamListenerMethods.class);

	private final ConfigurableListableBeanFactory beanFactory;
	private final String generatedConsumer = UUID.randomUUID().toString();
	private final List<RedisStreamSubscription> subscriptions = new ArrayList<>();

	RedisStreamListenerMethods(ConfigurableListableBeanFactory beanFactory) {
		this.beanFactory = beanFactory;
	}

	List<RedisStreamSubscription> subscriptions() {
		return subscriptions;
	}

	@Override
	public void afterSingletonsInstantiated() {
		Map<Object, Set<Method>> registered = new IdentityHashMap<>();
		for (var beanName : beanFactory.getBeanNamesForType(Object.class)) {
			if (ScopedProxyUtils.isScopedTarget(beanName)) {
				continue;
			}
			var methods = annotatedMethods(beanName);
			if (methods.isEmpty()) {
				continue;
			}
			var bean = beanFactory.getBean(beanName);
			methods.forEach((method, annotation) -> {
				if (registered.computeIfAbsent(bean, key -> new HashSet<>()).add(method)) {
					subscriptions.add(subscription(bean, method, annotation));
				}
			});
		}
		verifyConsumersExist();
	}

	private void verifyConsumersExist() {
		if (!subscriptions.isEmpty() && !beanFactory.containsLocalBean(RedisStreamsAutoConfiguration.CONSUMERS_BEAN)) {
			throw new IllegalStateException("Found @RedisStreamListener methods but nothing to run them. They need exactly "
					+ "one StringRedisTemplate, or a primary one");
		}
	}

	// A bean nobody uses may refer to classes that are not there; looking at it must not be what breaks the startup.
	private Map<Method, RedisStreamListener> annotatedMethods(String beanName) {
		try {
			var type = targetType(beanName);
			if (type == null || !AnnotationUtils.isCandidateClass(type, RedisStreamListener.class)) {
				return Map.of();
			}
			return MethodIntrospector.selectMethods(type,
					(MethodIntrospector.MetadataLookup<RedisStreamListener>) method -> AnnotatedElementUtils
							.findMergedAnnotation(method, RedisStreamListener.class));
		}
		catch (Throwable e) {
			log.debug("Could not look for @RedisStreamListener methods on bean {}", beanName, e);
			return Map.of();
		}
	}

	private @Nullable Class<?> targetType(String beanName) {
		var type = AutoProxyUtils.determineTargetClass(beanFactory, beanName);
		if (type == null || !ScopedObject.class.isAssignableFrom(type)) {
			return type;
		}
		return AutoProxyUtils.determineTargetClass(beanFactory, ScopedProxyUtils.getTargetBeanName(beanName));
	}

	private RedisStreamSubscription subscription(Object bean, Method method, RedisStreamListener annotation) {
		var consumer = resolve(annotation.consumer());
		var subscription = new RedisStreamSubscription(resolve(annotation.stream()), resolve(annotation.group()),
				consumer.isEmpty() ? generatedConsumer : consumer, listener(bean, method))
						.withAcknowledgeMode(annotation.acknowledgeMode());
		var exhaustedHandler = resolve(annotation.exhaustedHandler());
		return exhaustedHandler.isEmpty() ? subscription
				: subscription.withExhaustedHandler(beanFactory.getBean(exhaustedHandler, ExhaustedEntryHandler.class));
	}

	private static StreamListener<String, MapRecord<String, String, String>> listener(Object bean, Method method) {
		var parameters = method.getParameterTypes();
		if (parameters.length != 1 || (parameters[0] != Map.class && parameters[0] != MapRecord.class)) {
			throw new IllegalStateException("@RedisStreamListener method must take one argument, a Map<String, String> "
					+ "or a MapRecord<String, String, String>: " + method.toGenericString());
		}
		if (AopUtils.isCglibProxy(bean) && Modifier.isFinal(method.getModifiers())) {
			throw new IllegalStateException("@RedisStreamListener method of a proxied bean must not be final, it would run "
					+ "on the proxy whose fields are empty: " + method.toGenericString());
		}
		var invocable = AopUtils.selectInvocableMethod(method, bean.getClass());
		ReflectionUtils.makeAccessible(invocable);
		return parameters[0] == Map.class
				? entry -> ReflectionUtils.invokeMethod(invocable, bean, entry.getValue())
				: entry -> ReflectionUtils.invokeMethod(invocable, bean, entry);
	}

	private String resolve(String value) {
		var resolved = beanFactory.resolveEmbeddedValue(value);
		return resolved == null ? "" : resolved;
	}
}
