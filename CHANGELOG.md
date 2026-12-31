# Changelog

## 0.2.2 - 2026-12-31

- `WebhookData.PostPublished` for `post.published`, and `WebhookData.BotIncident`
  for `bot.incident_opened`, `bot.incident_updated` and `bot.incident_resolved`.
  They arrived as `WebhookData.Unknown` before.
- A stats token with an invisible character or a line break inside is refused
  with a fixed warning. The JDK's error quoted the whole token, so it ended up in
  the logs and in `Failed` events.
- A manual heartbeat that lands lifts the plan suspension. After an upgrade to
  Gold the next beat could still be up to 30 minutes away, which the API reads
  as an outage.
- Cancelling the coroutine that waits on a `post` function, for example with
  `withTimeout`, no longer ends that publisher.
- A `post` function called after `stop()` returns `skipped = "stopped"` without
  sending anything.
- A `withTimeout` that expires inside `serverCount` or the commands fetch is
  retried like any other failure instead of ending the publisher, and a
  `serverCount` that throws is reported as `Failed`.
- A `429` waits for its `Retry-After`. `X-RateLimit-Reset` only counts without
  one, so a host clock that runs behind no longer stretches the wait.
- A `cluster` whose id is not between 0 and `count - 1` leaves heartbeats off
  with `cluster-count-unknown` instead of sending beats the API rejects.

## 0.2.1 - 2026-11-12

- A shard leaves `guilds` out of its heartbeat until it is ready, so a restart's
  first beat cannot zero the listing's server count.
- A `429` is retried once its window lifts, when that comes before the next
  run.
- A `429` on a heartbeat no longer suspends stats and commands: the API limits
  them separately.
- Commands are retried every 5 minutes after a 5xx, a rate limit, a plan
  suspension or a failed fetch from Discord, until they land or are rejected.
- `minGap` cannot go below 60 seconds, `interval` cannot go below `minGap`, and
  the starting heartbeat `interval` is clamped to 15-60 seconds.
- A burst of shard transitions no longer pushes the out-of-band beat back, which
  could starve heartbeats past the API's grace window.
- `verifyWebhook` throws `IllegalArgumentException` for a blank secret before
  looking at the delivery, so a misconfiguration no longer reads as bad
  deliveries.
- Built with Gradle 9.9.0, tested with kotlinx-coroutines-test 1.11.0, and CI's
  actions are on their latest releases. The published dependencies are
  unchanged.

## 0.2.0 - 2026-10-18

- `WebhookData.ListingBumpReady` for `listing.bump_ready`, with `readyAt`.
- `408` and `425` are retried like 5xx; every other `4xx` is reported once and
  not retried.
- A `429` suspends for at most an hour.
- A shard transition beats no sooner than 10 seconds after the previous beat.
- Suspensions and gaps run on the monotonic clock, so a wall-clock jump cannot
  stretch or cut them short.
- The HTTP client is closed when the poster stops, on Java 21 and newer.
- A token pasted with surrounding whitespace or a leading `Bearer ` works.
- A blank webhook secret is rejected like an empty one.

## 0.1.0 - 2026-10-15

- `kord.autopost(token)`: posts server count, per-cluster shard heartbeats and global
  application commands to TheDiscordList, with the API's status handling (401 disables,
  403 suspends heartbeats, 404/409 disable one publisher, 429 suspends stats and commands
  together, 5xx retried with backoff).
- `cluster` and `serverCount` options for bots that split shards across processes.
- `verifyWebhook` for `X-TDL-Signature`, with typed payloads for every current event.
