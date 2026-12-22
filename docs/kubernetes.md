---
title: Deploying with worker IDs on Kubernetes
description: A FastAPI app on a Kubernetes Deployment with several replicas, getting worker IDs from Redis, with the StatefulSet and K8sOrdinalProvider alternative, TTL settings, pod restarts and how to check that no two pods share a worker ID.
---

# Deploying with worker IDs on Kubernetes

Every process that issues IDs needs a worker ID that no other live process has. On Kubernetes
the pods of a Deployment have random names and are replaced on every rollout, so a fixed ID
per pod does not work. This guide shows the two usual setups. Provider details are in
[Worker IDs](worker-ids.md).

| Workload | Provider | Why |
|---|---|---|
| Deployment, N replicas | `AsyncRedisProvider` (or Postgres, MySQL, ZooKeeper, etcd) | Each pod leases a free slot and gives it back on shutdown. |
| StatefulSet | `K8sOrdinalProvider` | The pod ordinal (`orders-api-0`, `orders-api-1`, ...) is stable and unique. |

## Deployment with Redis leases

The app creates its generator in the FastAPI lifespan, so a pod that cannot get a slot fails
at boot instead of on the first request:

```python no-run
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.providers.redis import AsyncRedisProvider


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    generator = SnowflakeGenerator(
        SnowflakeConfig(),
        worker_ids=AsyncRedisProvider(
            os.environ["REDIS_URL"],
            namespace="orders",  # fixed across deploys, one per system
            ttl_s=30,
        ),
    )
    await generator.astart()  # fails the boot if no slot is free
    app.state.generator = generator
    try:
        yield
    finally:
        await generator.aclose()  # gives the slot back at once


app = FastAPI(lifespan=lifespan)
```

Install the extra in the image: `pip install 'snowflakekit[redis]'`. A matching Deployment:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: orders-api
spec:
  replicas: 3
  strategy:
    rollingUpdate:
      maxSurge: 1
      maxUnavailable: 0
  selector:
    matchLabels: {app: orders-api}
  template:
    metadata:
      labels: {app: orders-api}
    spec:
      terminationGracePeriodSeconds: 30
      containers:
        - name: api
          image: example/orders-api:1
          env:
            - name: REDIS_URL
              valueFrom:
                secretKeyRef: {name: orders-redis, key: url}
          readinessProbe:
            httpGet: {path: /healthz, port: 8000}
```

### How many pods can run

The default layout has 5 node bits and 5 worker bits, so the `combined` target has
`32 x 32 = 1024` slots. During a rolling update the old and new pods run together, so the
number of replicas plus `maxSurge` must stay below that. If you need more, change the layout
(see [Layouts and presets](layouts.md)), not the Deployment.

### TTL and timeouts

- `ttl_s` is how long a pod may go without a successful renewal before it stops issuing IDs.
  The generator renews every `ttl_s / 3` and stops issuing `ttl_s / 5` before the lease would
  expire. The default is 30 s: renew every 10 s, stop issuing after 24 s.
- Choose `ttl_s` from how long you can tolerate a Redis outage with no new IDs, not from how
  fast you want a crashed pod's slot back. A shorter TTL frees a slot sooner and makes a short
  Redis blip stop ID generation sooner.
- `AsyncRedisProvider` sets socket and connect timeouts to `ttl_s / 6` for you. If you pass
  your own Redis client to `RedisProvider`, set `socket_timeout` and `socket_connect_timeout`
  to at most `ttl_s / 6`.
- Keep `terminationGracePeriodSeconds` above the time your app needs to close, so `aclose()`
  can release the slot.

### What happens when a pod restarts

- **Normal shutdown or rollout.** Kubernetes sends SIGTERM, the lifespan runs `aclose()`, and
  the slot and the last timestamp are released at once. The next pod can use that slot
  immediately.
- **Crash or kill.** The slot stays taken until its lease expires (up to `ttl_s`). A new pod
  takes any free slot meanwhile, so leave some slots spare.
- **A slot is reused.** The new holder starts above the last timestamp the old holder issued,
  so IDs from one slot never repeat, even if the new pod's clock is behind.
- **Redis is down.** A running pod keeps issuing IDs until it is `ttl_s / 5` from expiry, then
  stops; a new pod cannot boot. See [Clocks, forks and fencing](clock-fork-fencing.md).

### Check that no two pods share a worker ID

Each pod exposes the ID it holds, for example on a health endpoint or in its startup log:

```python no-run
@app.get("/healthz")
async def healthz() -> dict[str, int]:
    generator = app.state.generator
    return {"node": generator.node_id, "worker": generator.worker_id}
```

Then compare the pods:

```sh
for pod in $(kubectl get pods -l app=orders-api -o name); do
  kubectl exec "$pod" -- python -c \
    "import urllib.request as u; print(u.urlopen('http://localhost:8000/healthz').read().decode())"
done | sort | uniq -d
```

Output means two pods share a pair; an empty result means every pod has its own. The lease
backend is the source of truth: each held slot is one Redis key, so the number of keys is the
number of live pods.

```sh
redis-cli --scan --pattern '{snowflakekit:orders}:w:*' | wc -l
```

Alert on `generator.stats().lease_renew_failures`, which counts failed renewals.

## StatefulSet with the ordinal as worker ID

A StatefulSet gives each pod a stable name and ordinal. `K8sOrdinalProvider` reads the
ordinal and uses it as the worker ID, so there is no Redis and nothing to lease:

```python
from snowflakekit import SnowflakeConfig, SnowflakeGenerator
from snowflakekit.providers.k8s import K8sOrdinalProvider

for hostname in ("orders-api-0", "orders-api-1", "orders-api-2"):
    provider = K8sOrdinalProvider(target="worker", environ={"HOSTNAME": hostname})
    with SnowflakeGenerator(SnowflakeConfig(), worker_ids=provider) as gen:
        print(hostname, gen.worker_id)  # 0, 1, 2
```

Expose the pod index from the downward API so it does not depend on the hostname format:

```yaml
env:
  - name: POD_INDEX
    valueFrom:
      fieldRef:
        fieldPath: metadata.labels['apps.kubernetes.io/pod-index']
```

- The ordinal must fit the target: `target="worker"` has 32 slots in the default layout, and
  an ordinal above that raises `ConfigError` at startup.
- Two StatefulSets with the same provider settings collide. Give the second one a different
  `offset`.
- A pod that restarts keeps its ordinal. A static ID has no lease and no stored last timestamp,
  so what protects against a clock that moves backwards is the generator's clock policy; see
  [Clocks, forks and fencing](clock-fork-fencing.md).

To check for duplicates, list the pods and their ordinals: `kubectl get pods -l app=orders-api`
shows `orders-api-0` to `orders-api-N`, and every ordinal appears once by construction.

## Which one to use

Use the StatefulSet when you already run one or need stable pod identity anyway. Use a Deployment
with a lease provider when you want ordinary rollouts, autoscaling, and a backend you already
operate. Do not use `K8sOrdinalProvider` on a Deployment: its pod names have no ordinal.
