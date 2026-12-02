# spring-redis-streams

Consumer-group subscriptions to Redis Streams for Spring Boot, built on Spring Data Redis.

This library only consumes. To send Spring Modulith events to Redis Streams, see [spring-modulith-events-redis](https://github.com/m-a-king/spring-modulith-events-redis). Neither needs the other.

> Work in progress and not published to Maven Central yet.

## Usage

Declare a subscription as a bean:

```java
@Bean
RedisStreamSubscription orders(Billing billing) {
    return new RedisStreamSubscription("orders", "billing", "billing-" + UUID.randomUUID(),
            entry -> billing.charge(entry.getValue()));
}
```

The arguments are the stream, the consumer group, this instance's consumer name and the listener. On top of Spring Data Redis' listener container you get:

- **Acknowledgement after handling.** An entry is acknowledged when your listener returns and stays pending when it throws.
- **Reading that survives errors.** An exception does not end the subscription, and a deleted stream or group is created again.
- **Take-over of abandoned entries.** Entries another consumer read but did not acknowledge in time are handed to your listener.
- **A delivery limit.** An entry that keeps failing is given up on instead of being retried forever.
- **Graceful shutdown.** Entries being handled can finish before the Redis connection closes.

The same entry can arrive more than once, so the listener must tolerate duplicates. It can even arrive concurrently if it is not finished within `abandoned-after` of being read, which includes waiting for the entries read together with it.

### Acknowledgement

`subscription.withAcknowledgeMode(...)` changes what happens to a handled entry:

| Mode | Effect |
|---|---|
| `ACKNOWLEDGE` (default) | Acknowledged, stays in the stream |
| `ACKNOWLEDGE_AND_DELETE` | Acknowledged, and deleted if no other group still has to acknowledge it. Use it in every group of the stream. Needs Redis 8.2 |
| `MANUAL` | Nothing, your listener acknowledges |

### Entries that keep failing

After `redis-streams.reclaim.max-deliveries` deliveries an entry no longer goes to the listener. What happens then is up to you:

```java
new RedisStreamSubscription("orders", "billing", consumer, listener)
        .withExhaustedHandler(entry -> failures.record(entry.getId().getValue(), entry.getValue()));
```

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
| `redis-streams.reclaim.abandoned-after` | `30s` | Idle time after which an entry is taken over |
| `redis-streams.reclaim.batch-size` | `100` | How many abandoned entries a scan looks up at once |
| `redis-streams.reclaim.max-deliveries` | `10` | How often an entry is delivered in total |

## Known limitations

- Consumer names of stopped instances are not removed from the group.

## Compatibility

Java 17 or later. Tested with Spring Boot 4.2 and 4.1 against Redis 8.10.
