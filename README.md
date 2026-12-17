<p align="center">
  <img src=".github/assets/banner.webp" alt="better-world-redis, a Redis backend for the Workflow SDK. Install with pnpm add better-world-redis. The order workflow runs from reservation to shipping." width="100%">
</p>

<p align="center">
  <a href="https://www.npmjs.com/package/better-world-redis"><img src="https://img.shields.io/npm/v/better-world-redis?label=npm&color=e4372c" alt="npm version"></a>
  <img src="https://img.shields.io/node/v/better-world-redis?color=e4372c" alt="Node.js 22.13 or later">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-e4372c" alt="Apache 2.0 license"></a>
</p>

# better-world-redis

Use Redis as the backend for [Workflow SDK v5](https://workflow-sdk.dev/worlds).
One Redis instance stores run history, queues work and streams progress.
If your app restarts while an order waits for approval, the workflow
picks up where it left off.

## Quick start

For an existing app, use Node.js 22.13+, `workflow@^5.9.0` and Redis 7+
with a single primary. Starting from scratch?
[Try the example](#try-the-example).

```sh
pnpm add better-world-redis
```

Set these variables in the shell where you start your app. Change the URL
and port to match your Redis instance and your app's HTTP server.

```sh
export WORKFLOW_TARGET_WORLD=better-world-redis
export WORKFLOW_REDIS_URL=redis://localhost:6379
export PORT=3000
```

Start your app as usual and trigger a workflow. In a second shell with the
same variables, check that the run appears in the Workflow CLI.

```sh
pnpm exec workflow inspect runs
```

**Run stuck in `pending`?** Workers deliver work to `http://localhost:$PORT`.
If the app runs elsewhere, set `WORKFLOW_LOCAL_BASE_URL` to the app's base
URL as seen by the workers.

## Try the example

The [Hono example](examples/hono-orders) simulates an order from reservation
to shipping. You'll need Node.js 22.13+, pnpm and Docker.

```sh
git clone https://github.com/victor-teles/worlds-redis.git
cd worlds-redis/examples/hono-orders
pnpm install
pnpm redis     # skip if Redis is already running on localhost:6379
pnpm dev
```

In another terminal, place an order.

```sh
curl -s http://localhost:3000/orders \
  -H 'Content-Type: application/json' \
  -d '{"email":"ada@example.com","item":"keyboard","quantity":2}'
```

Copy the `orderId` and `runId` from the response into the commands below.
Approve the order within two minutes, then follow its progress.

```sh
curl -s http://localhost:3000/orders/ORDER_ID/approval \
  -H 'Content-Type: application/json' \
  -d '{"approved":true,"reviewer":"sam"}'

curl -N http://localhost:3000/runs/RUN_ID/progress
```

The stream replays earlier steps and ends with `shipped`. To test recovery,
stop the app after `charged`, wait ten seconds and run `pnpm dev` again.
Reconnect to the same stream to see the order ship.

## Configuration

The SDK calls its backend a [World](https://workflow-sdk.dev/worlds).
You can select it in code with `setWorld()`, as the
[example plugin](examples/hono-orders/plugins/start-world.ts) does.

```ts
import { createWorld } from 'better-world-redis';
import { setWorld } from 'workflow/runtime';

const world = createWorld();
setWorld(world);
await world.start();
```

Workers normally start when the app first queues work. Calling `world.start()` at
boot also [checks for work that needs to resume](docs/operations.md#recovery-of-lost-wakes).
Call `await world.close()` on shutdown. The CLI runs in a separate process,
so it still needs `WORKFLOW_TARGET_WORLD` and the same Redis settings.

See [all options and defaults](docs/reference.md#configuration) and
[supported SDK features](docs/reference.md#capabilities).

## Operational requirements

Use a single Redis primary with AOF persistence and `maxmemory-policy noeviction`.
Redis Cluster is unsupported. Failover can lose acknowledged writes, so
give external actions such as charges a stable idempotency key.

- [Production setup](docs/operations.md#operational-requirements), [deployments](docs/operations.md#deployments) and [parked messages](docs/operations.md#delivery-failures-and-parked-messages)
- [Health and diagnostics](docs/operations.md#health-and-diagnostics) and [Redis recovery](docs/redis-recovery.md)
- [Data retention and pruning](docs/data.md#data-retention-and-pruning) and [run encryption](docs/data.md#run-encryption)
- [Performance and memory usage](docs/performance.md)

## Development

See the [development guide](docs/development.md) for local tests, the
[Workflow SDK end-to-end suite](docs/development.md#end-to-end-suite) and releases.

## License

[Apache-2.0](LICENSE)
