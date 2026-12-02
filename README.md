# spring-redis-streams

Consumer-group subscriptions to Redis Streams for Spring Boot, built on Spring Data Redis.

This library only consumes. To send Spring Modulith events to Redis Streams, see [spring-modulith-events-redis](https://github.com/m-a-king/spring-modulith-events-redis). Neither needs the other.

> Work in progress and not published to Maven Central yet.

## Usage

Declare a subscription as a bean:

```java
@Bean
RedisStreamSubscription orders(StringRedisTemplate redis, Billing billing) {
    return new RedisStreamSubscription("orders", "billing", "billing-" + UUID.randomUUID(), entry -> {
        billing.charge(entry.getValue());
        redis.opsForStream().acknowledge("billing", entry);
    });
}
```

The arguments are the stream, the consumer group, this instance's consumer name and the listener. On top of Spring Data Redis' listener container you get:

- **Acknowledgement by the listener.** An entry stays pending until your code acknowledges it.
- **Reading that survives errors.** An exception does not end the subscription, and a deleted stream or group is created again.
- **Take-over of abandoned entries.** Entries another consumer read but did not acknowledge in time are handed to your listener.
- **Graceful shutdown.** Entries being handled can finish before the Redis connection closes.

The same entry can arrive more than once, even concurrently if handling takes longer than `abandoned-after`, so the listener must tolerate duplicates.

## Configuration

| Property | Default | Meaning |
|---|---|---|
| `redis-streams.consumer.poll-timeout` | `1s` | How long one read blocks. Keep it below `spring.data.redis.timeout` |
| `redis-streams.consumer.batch-size` | `10` | Most entries one read returns |
| `redis-streams.consumer.retry-delay` | `1s` | Pause after a failed read or a listener exception |
| `redis-streams.consumer.stop-timeout` | `10s` | How long shutdown waits for entries being handled |
| `redis-streams.reclaim.interval` | `30s` | Pause between scans for abandoned entries |
| `redis-streams.reclaim.abandoned-after` | `30s` | Idle time after which an entry is taken over |
| `redis-streams.reclaim.batch-size` | `100` | Most entries taken over per stream and scan |

## Known limitations

- An entry whose listener always fails is retried without a limit.
- Consumer names of stopped instances are not removed from the group.

## Compatibility

Java 17 or later. Tested with Spring Boot 4.2 and 4.1 against Redis 8.10.
