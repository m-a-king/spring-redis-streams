# spring-redis-streams

Consumer-group subscriptions to Redis Streams for Spring Boot, built on Spring Data Redis.

This library only consumes. To send Spring Modulith events to Redis Streams, see [spring-modulith-events-redis](https://github.com/m-a-king/spring-modulith-events-redis). Neither needs the other.

## Installation

Available from Maven Central:

```kotlin
dependencies {
    implementation("io.github.m-a-king:spring-redis-streams:1.0.2")
}
```

```xml
<dependency>
    <groupId>io.github.m-a-king</groupId>
    <artifactId>spring-redis-streams</artifactId>
    <version>1.0.2</version>
</dependency>
```

Your application brings Spring Data Redis itself, for example with `spring-boot-starter-data-redis`. What changed between versions is in the [releases](https://github.com/m-a-king/spring-redis-streams/releases).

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
- **Retries that back off.** An entry whose listener threw is delivered again, after a wait that grows with every delivery.
- **A delivery limit.** An entry that keeps failing is given up on instead of being retried forever.
- **Graceful shutdown.** Entries being handled can finish before the Redis connection closes.
- **No leftover consumers.** An instance removes its name from the group when it stops, and on start the names of instances that died over an hour ago. A name that still holds pending entries is kept.

## Before you rely on it

Four things every listener has to be built for:

1. **The same entry can arrive more than once.** Delivery is at least once. Make the listener idempotent.
2. **The listener must be thread-safe.** New entries arrive one at a time, but a retried or taken-over entry arrives on another thread and can overlap with one of them.
3. **Every application needs its own group name.** Instances of one application share a group and split its entries. Two applications sharing a group would each see only part of them.
4. **A new group reads the stream from the beginning.** A group that does not exist yet is created at startup and gets everything the stream already holds, not only what is added afterwards.

[What to expect](#what-to-expect) has the rest.

## Acknowledgement

`acknowledgeMode` on the annotation, or `withAcknowledgeMode(...)` on a subscription, changes what happens to a handled entry:

| Mode | Effect |
|---|---|
| `ACKNOWLEDGE` (default) | Acknowledged, stays in the stream |
| `ACKNOWLEDGE_AND_DELETE` | Acknowledged, and deleted if no other group still has to acknowledge it. Needs Redis 8.2 |
| `MANUAL` | Nothing, your listener acknowledges before it returns. An entry still pending after that is delivered again |

**`ACKNOWLEDGE_AND_DELETE` only empties a stream when every group of that stream uses it.**

- Redis deletes an entry at the moment a group acknowledges it and no other group is waiting for it.
- A group that merely acknowledges does not delete, so an entry it acknowledges last stays forever.
- An application whose own subscriptions to one stream mix `ACKNOWLEDGE_AND_DELETE` and `ACKNOWLEDGE` does not start.
- Groups of other applications cannot be checked. Neither can a `MANUAL` listener, which has to acknowledge with `XACKDEL ... ACKED` itself.

## Retries

An entry whose listener threw stays pending, and a later scan delivers it again. Redis has no way to reject an entry, so this is the same mechanism that takes over the entries of an instance that died.

The wait before another delivery starts at `abandoned-after` and is multiplied by `backoff-multiplier` for every delivery the entry already had, up to `max-backoff`. With the defaults:

| Delivery | Wait since the one before |
|---|---|
| 2 | 30s |
| 3 | 1m |
| 4 | 2m |
| 5 | 4m |
| 6 | 8m |
| 7 to 10 | 10m each |

- The wait counts from about the moment the listener failed.
- A delivery happens at the first scan after the wait, so `interval` is the granularity. With the defaults the second delivery comes 30 to 60 seconds after the failure.
- Set `backoff-multiplier` to `1` for the same wait every time.
- For retries faster than a scan, retry inside the listener.

### Entries that keep failing

After `redis-streams.reclaim.max-deliveries` deliveries an entry no longer goes to the listener. What happens then is up to you:

```java
@RedisStreamListener(stream = "orders", group = "billing", exhaustedHandler = "orderFailures")
void charge(Map<String, String> order) {
    // ...
}

@Bean
ExhaustedEntryHandler orderFailures(Failures failures) {
    return exhausted -> failures.record(exhausted.group(), exhausted.entry().getId().getValue(), exhausted.entry().getValue());
}
```

On a subscription bean use `withExhaustedHandler(...)`.

- The entry leaves the pending list when the handler returns. Without a handler an error is logged instead.
- The entry stays in the stream in either case. Delete it in the handler if it should go. Another group using `ACKNOWLEDGE_AND_DELETE` can delete it as well.
- An entry is given up on `abandoned-after` after its last delivery, without the longer wait of a retry.
- Reading an entry counts as a delivery even when the instance stops before the listener runs, so keep the limit well above 1.

## What to expect

### In every application

- **Duplicates.** An entry arrives again when an instance stopped right before acknowledging it.
- **Slow listeners keep their entries.** An entry is not taken over while the instance that read it still works on it, or on an entry read together with it, however long that takes. Give a listener that can hang a timeout of its own, or everything read with that entry waits until the instance stops.
- **A failing listener slows its subscription down.** After every listener exception the subscription pauses for `retry-delay` before the next entry, so a broken dependency is not hammered.
- **Redis must be reachable at startup.** Groups are created then, and the application does not start without it.
- **One connection per subscription with Lettuce.** A blocking read cannot share a connection. Without a connection pool every subscription keeps one of its own for reading. With a pool it borrows one for each read and returns it before the listener runs.

### Rarely

- **An entry handled by two instances at once.** When an instance was paused or cut off from Redis for longer than `abandoned-after`, another takes its entries over, and the first one carries on with them when it comes back.
- **A read that fails once after the network changed.** If the connection a subscription keeps dies without the network noticing, that subscription stands still for one command timeout (`spring.data.redis.timeout`) and then reads on a new one. See [Operating it](#operating-it) for how that looks in the log.
- **A dead instance is told apart only by time.** Its entries wait like failed ones do: `abandoned-after` if they were delivered once, longer if they had failed before.
- **Entries deleted from under an instance are still handled.** When an entry an instance read is trimmed or deleted before its turn, the instance may hold the only copy and hands it to the listener anyway. With `ACKNOWLEDGE_AND_DELETE` that can be an entry another instance already finished.
- **A group deleted while the application runs** is created again and reads the stream from the start.
- **Two subscriptions of one application to the same group** split its entries like two applications would. This is logged as a warning at startup.

## Operating it

The library reports through the log, with loggers under `io.github.m_a_king.redis.streams`.

| Level | Message starts with | Meaning |
|---|---|---|
| ERROR | `Could not read stream` | A read failed: Redis could not be reached, the connection died or the group is gone. The subscription tries again after `retry-delay` |
| INFO | `Reading stream ... again after N failed attempt(s)` | Reading works again. Logged once after failed reads |
| ERROR | `Could not handle entry` | The listener threw. The entry stays pending and is retried |
| WARN | `Could not handle taken-over entry` | The listener threw again on a retry or on an entry taken over from another instance |
| ERROR | `Giving up on entry` | An entry used up its deliveries and no `ExhaustedEntryHandler` is set |
| WARN | `Could not take over entries` | A scan for abandoned entries failed. The next scan tries again |
| WARN | `Could not renew` | Entries being handled could not be kept. Another instance may take them over and handle them too |
| WARN | `Could not remove unused consumers` | Consumer names could not be cleaned up. Harmless: a later start removes them |
| WARN | `Could not recreate group` | The group is missing and could not be created again. Reading keeps failing until it can |

What to alert on:

- **`Giving up on entry`, every time.** The listener will not see that entry again.
- **`Could not read stream`, when it repeats.** A single line followed by `Reading stream ... again` is a connection that was replaced, for example after the network of the host was restarted. Lines that keep coming without that line mean Redis cannot be reached.
- **`Could not handle entry`, by rate.** One is a retry. Many are a listener or a dependency that is down.

Pending entries are the other signal. `XPENDING <stream> <group>` shows how many entries wait for an acknowledgement and how often each was delivered.

## Configuration

Every property has a default, so none is required:

```yaml
redis-streams:
  consumer:
    batch-size: 10
    stop-timeout: 10s
  reclaim:
    abandoned-after: 30s
    max-deliveries: 10
```

| Property | Default | Meaning |
|---|---|---|
| `redis-streams.consumer.poll-timeout` | `1s` | How long one read blocks. Keep it below `spring.data.redis.timeout` |
| `redis-streams.consumer.batch-size` | `10` | Most entries one read returns |
| `redis-streams.consumer.retry-delay` | `1s` | Pause after a failed read or a listener exception |
| `redis-streams.consumer.stop-timeout` | `10s` | How long shutdown waits for entries being handled |
| `redis-streams.reclaim.interval` | `30s` | Pause between scans for abandoned entries |
| `redis-streams.reclaim.abandoned-after` | `30s` | How long after an instance failed, or stopped working on, an entry another delivery is due |
| `redis-streams.reclaim.backoff-multiplier` | `2` | By how much that wait grows with every delivery the entry already had. `1` keeps it the same |
| `redis-streams.reclaim.max-backoff` | `10m` | The longest wait before another delivery |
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

- Do not declare those subscriptions as beans, or they run on the primary connection too.
- `@RedisStreamListener` methods always use the primary connection.
- Declare the primary `StringRedisTemplate` yourself as well and mark it `@Primary`. Spring Boot stops creating its own once the application defines one, and the only one left would be taken for the primary.
- `RedisStreamsProperties.defaults()` gives the default settings in code, and its `with...` methods change single values.

## Compatibility

Java 17 or later and Spring Boot 4.1.2 or later. Tested with Spring Boot 4.2 and 4.1 against Redis 8.10, using Lettuce. `ACKNOWLEDGE_AND_DELETE` needs Redis 8.2 or later; the other modes use commands Redis has had since 6.2.

## License

[Apache License 2.0](LICENSE)
