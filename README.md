# spring-redis-streams

Consumer-group subscriptions to Redis Streams for Spring Boot, built on Spring Data Redis.

This library only consumes. To send Spring Modulith events to Redis Streams, see [spring-modulith-events-redis](https://github.com/m-a-king/spring-modulith-events-redis). Neither needs the other.

> Early version. The API can still change, and it is not on Maven Central yet.

## Installation

Available from [JitPack](https://jitpack.io/#m-a-king/spring-redis-streams):

```kotlin
repositories {
    maven("https://jitpack.io") {
        content { includeGroup("com.github.m-a-king") }
    }
}

dependencies {
    implementation("com.github.m-a-king:spring-redis-streams:v0.1.0")
}
```

## Usage

Annotate a bean method with the stream and the consumer group:

```java
@RedisStreamListener(stream = "orders", group = "billing")
void charge(Map<String, String> order) {
    // ...
}
```

The argument is either the fields as `Map<String, String>` or the whole entry as `MapRecord<String, String, String>`. Attributes can contain `${...}` placeholders.

A subscription can also be declared as a bean. The arguments are the stream, the consumer group, this instance's consumer name and the listener:

```java
@Bean
RedisStreamSubscription orders(Billing billing) {
    return new RedisStreamSubscription("orders", "billing", "billing-" + UUID.randomUUID(),
            entry -> billing.charge(entry.getValue()));
}
```

You get:

- **Acknowledgement after handling.** An entry is acknowledged when your listener returns and stays pending when it throws.
- **Reading that survives errors.** An exception does not end the subscription, and a deleted stream or group is created again.
- **Take-over of abandoned entries.** Entries another consumer read but did not acknowledge in time are handed to your listener.
- **A delivery limit.** An entry that keeps failing is given up on instead of being retried forever.
- **Graceful shutdown.** Entries being handled can finish before the Redis connection closes.
- **No leftover consumers.** An instance removes its name from the group when it stops, and on start the names of instances that died over an hour ago. A name that still holds pending entries is kept.

The same entry can arrive more than once, so the listener must tolerate duplicates. That happens when an instance stopped right before acknowledging it, and even concurrently when an instance was paused or cut off from Redis for longer than `abandoned-after`.

Other than that, an entry is not taken over while the instance that read it still works on it, or on an entry read together with it, however long that takes. Give a listener that can hang a timeout of its own, or everything read with that entry waits until the instance stops.

### Acknowledgement

`acknowledgeMode` on the annotation, or `withAcknowledgeMode(...)` on a subscription, changes what happens to a handled entry:

| Mode | Effect |
|---|---|
| `ACKNOWLEDGE` (default) | Acknowledged, stays in the stream |
| `ACKNOWLEDGE_AND_DELETE` | Acknowledged, and deleted if no other group still has to acknowledge it. Use it in every group of the stream. Needs Redis 8.2 |
| `MANUAL` | Nothing, your listener acknowledges before it returns. An entry still pending after that is delivered again |

### Entries that keep failing

After `redis-streams.reclaim.max-deliveries` deliveries an entry no longer goes to the listener. What happens then is up to you:

```java
@RedisStreamListener(stream = "orders", group = "billing", exhaustedHandler = "orderFailures")
void charge(Map<String, String> order) {
    // ...
}

@Bean
ExhaustedEntryHandler orderFailures(Failures failures) {
    return entry -> failures.record(entry.getId().getValue(), entry.getValue());
}
```

On a subscription bean use `withExhaustedHandler(...)`.

The entry leaves the pending list when the handler returns. Without a handler an error is logged instead. This library does not delete the entry from the stream in either case, but another group using `ACKNOWLEDGE_AND_DELETE` can.

Reading an entry counts as a delivery even when the instance stops before the listener runs, so keep the limit well above 1.

## Configuration

| Property | Default | Meaning |
|---|---|---|
| `redis-streams.consumer.poll-timeout` | `1s` | How long one read blocks. Keep it below `spring.data.redis.timeout` |
| `redis-streams.consumer.batch-size` | `10` | Most entries one read returns |
| `redis-streams.consumer.retry-delay` | `1s` | Pause after a failed read or a listener exception |
| `redis-streams.consumer.stop-timeout` | `10s` | How long shutdown waits for entries being handled |
| `redis-streams.reclaim.interval` | `30s` | Pause between scans for abandoned entries |
| `redis-streams.reclaim.abandoned-after` | `30s` | How long after an instance stopped working on an entry another delivery is due |
| `redis-streams.reclaim.batch-size` | `100` | How many abandoned entries a scan looks up at once |
| `redis-streams.reclaim.max-deliveries` | `10` | How often an entry is delivered in total |

## Several Redis connections

Subscriptions use the only, or the primary, `StringRedisTemplate`. For another connection create your own `RedisStreamConsumers` and pass it the subscriptions it should run:

```java
@Bean
RedisStreamConsumers reportConsumers(@Qualifier("reports") StringRedisTemplate redis,
        RedisStreamsProperties properties) {
    return new RedisStreamConsumers(redis, List.of(new RedisStreamSubscription(...)), properties);
}
```

Do not declare those subscriptions as beans, or they run on the primary connection too. `@RedisStreamListener` methods always use the primary connection.

## Compatibility

Java 17 or later. Tested with Spring Boot 4.2 and 4.1 against Redis 8.10.

## License

[Apache License 2.0](LICENSE)
