# Mini 3: Micro-Redis Cluster
This mini project turns the `Micro-Redis` in Mini 2 into a cluster. Keys are spread over several storage nodes with consistent hashing, clients talk to it with plain `redis-cli`, and storage nodes can join or leave while traffic is flowing, without losing an acknowledged write.

## Brief Overview/ Flow
```
 redis-cli / mrc-check
        │  RESP
        ▼
 ┌──────────────┐  ┌──────────────┐          ┌───────────────────┐
 │ router :6379 │  │ router :6380 │ —-RING—-▶│ coordinator :7400 │◀-- cluster-ctl
 └──────┬───────┘  └──────┬───────┘          └─────────┬─────────┘
        │ GET/SET/… to the key's owner                 │ MIG.BEGIN / DUMP / LOAD / COMMIT
        ▼                 ▼                            ▼
 ┌────────────┐   ┌────────────┐   ┌────────────┐
 │ node :7001 │   │ node :7002 │   │ node :7003 │  …more join and leave at runtime
 └────────────┘   └────────────┘   └────────────┘
```
### Processes
Process | Binary | Job |
--------|--------|-----|
**storage node** | node | stores the keys it owns
**router** | router | speaks `RESP` to clients & forwards each command to the key's owner
**coordinator**	| coordinator |	holds the authoritative ring
**operator CLI** | cluster-ctl | `status`, `add-node`, `remove-node` (talks only to the coordinator)

Everything speaks `RESP2`, so any process can be inspected with `redis-cli`.

## Running the Cluster

### Prerequisites
* `Rust` and `cargo`
* `redis-cli` 
* `mrc-check`, from the course tools:

    ```bash
    git clone https://github.com/cs-muic/goms-2026-t1-tools.git

    cd goms-2026-t1-tools && cargo install --path mrc-check   # puts it on your PATH (ease of access)
    ```
    Sometimes the open-file limit can be too low in the terminal, so to raise it, I use (running `cargo test` and `mrc-check` will need it but the scripts do it at the start):
    ```bash
    ulimit -n 10240
    ```

### Build & Test
1. **Clone the Repository**

    Clone the repository, then `cd` into the `micro_redis_cluster` directory (where the `Cargo` files are present)

    ```bash
    git clone https://github.com/BipasaPradhan/Micro-Redis-Cluster.git

    cd micro_redis_cluster
    ```
2. **Build & Run Tests**
    ```bash
    cargo build --release
    cargo test
    ```

### Starting a Cluster (One Machine)
Make sure that the scripts are executable with:
```bash
chmod +x scripts/*.sh
```

Then, 
```bash
./scripts/start-cluster.sh                       # default 1000 virtual nodes

VNODES=10 ./scripts/start-cluster.sh.            # 10 virtual nodes
```
This starts:

* A coordinator on `127.0.0.1:7400`
* Storage nodes on `:7001`, `:7002`, `:7003` (100 virtual nodes each) 
* Routers on `:6379` and `:6380`. 

Logs and pid files go to `run/`. 

(Port 7400, not 7000, because macOS's AirPlay Receiver listens on 7000.)

### Stoping a Cluster (One Machine)
```bash
./scripts/stop-cluster.sh
```

>NOTE: The other script (e.g. start and stop node, coordinator, etc.) are for it the experiment were to be ran on different machines (not tested).

### Talking to the Cluster
You can use `redis-cli` to issue commands
```bash
redis-cli -p 6379 SET greeting hello

redis-cli -p 6380 GET greeting                 # "hello"

redis-cli -p 6379 RPUSH queue a b c

redis-cli -p 6380 LRANGE queue 0 -1

redis-cli -p 6379 EXISTS greeting queue nope   # 2
```
Talking to a storage node directly shows the ownership check: a node refuses keys it doesn't own.
```bash
redis-cli -p 7001 GET greeting                 # "hello", or (error) NOTOWNER 1
```

### Using cluster-ctl
```bash
CTL=./target/release/cluster-ctl       # --coordinator defaults to 127.0.0.1:7400

$CTL status      # epoch, nodes, keys per node, change in progress

$CTL status --watch      # the same, refreshed every 0.5 s until Ctrl-C

./scripts/start-node.sh 7004      # a fresh, empty node (will print 127.0.0.1:7004)

$CTL add-node 127.0.0.1:7004      # returns once its keys have arrived
# adding 127.0.0.1:7004: done, epoch 2, 270 keys moved in 5 ms

$CTL remove-node 127.0.0.1:7001      # returns once its keys have been moved off
# removing 127.0.0.1:7001: done, epoch 3, <n> keys moved in <t> ms

MRC_NODE_ADDR=127.0.0.1:7001 ./scripts/stop-node.sh   # safe to stop, shut down and remove
```
While a change runs, add-node / remove-node show its progress. 

`cluster-ctl` exits `0` when the change has finished, and `1` with a message if it was rejected.

### Running mrc-check against it 
>NOTE: This is assuming mrc-check is added to path (if not, build it, and instead of using `mrc-check` use the path to the binary (in target) instead.)

```bash
# Example
./scripts/stop-cluster.sh; ./scripts/start-cluster.sh
mrc-check run --router 127.0.0.1:6379 --router 127.0.0.1:6380 \
  --node 127.0.0.1:7001 --node 127.0.0.1:7002 --node 127.0.0.1:7003 \
  --start-node ./scripts/start-node.sh \
  --stop-node ./scripts/stop-node.sh \
  --ctl './target/release/cluster-ctl --coordinator 127.0.0.1:7400' \
  --router-pid @run/router-6380.pid
```
`scripts/check-all.sh` runs 14 checker scenarios in a row, each on a fresh cluster and prints a summary. 

```bash
scripts/check-all.sh            # all of them,
scripts/check-all.sh quick      # the three basic ones the spec requires

MRC_CHECK=/path/to/goms-2026-t1-tools/target/release/mrc-check scripts/check-all.sh quick                    # if the checker is not in PATH, we need to specify path.      
```

## How It Works & Protocol

### Placing Keys 
Each storage node gets 100 virtual nodes (configurable) on a ring of $2^{64}$ positions:
* Virtual node `i` of the node at address `a` sits at `xxh3_64("a#i")`. 

* A key sits at `xxh3_64(key)` (seed 0) and belongs to the first virtual node at or after it, wrapping around. 

The placement is deterministic, so every process builds the identical ring from `(epoch, vnodes, node addresses)`.

### Routing
A router fetches the ring from the coordinator at start-up, answers `PING` and `SELECT` itself, forwards single-key commands to the key's owner, and splits `EXISTS` by owner and adds up the counts. Each client connection gets its own connection, so a client's requests stay in order and replies can't get mixed up.

### Ownership (How is it checked)
A storage node never trusts the router: it checks every command against its
own view of the ring, `current`, and during a membership change also the `next` node.

The check and the command run **under the same lock** (to prevent writes being lost & copying over stale data). 

| Key | No change underway | During a change |
|---|---|---|
| owned now and after (staying) | run | run |
| owned now, not after (leaving) | run | **refuse** |
| not owned now, owned after (arriving) | refuse | **hold** |
| not owned either way | refuse | refuse |

* *Refuse* means replying with `-NOTOWNER <epoch>`. The command does not run. 

* *Hold* means to wait until the change commits, then check again. A node with no ring yet refuses everything.

### Migration: freeze, copy, flip
`add-node` / `remove-node` move the cluster from ring R (epoch *e*) to R′ (epoch *e + 1*). Only the keys whose owner differs between the process move. The coordinator runs one change at a time:

1. **BEGIN** on nodes gaining keys: they start holding arriving keys.

2. **Publish** *R′*, so routers can get the new ring.

3. **BEGIN** on nodes losing keys: they start refusing leaving keys (not running them), freezing their values.

4. **Copy** the leaving keys to their new owners

5. **COMMIT** on every node: held commands run on the copied data, and old owners delete what they handed over.

`cluster-ctl` returns once step 5 is done.

### Why an acknowledged write is never lost

* A write is acknowledged only after it was applied under the ownership lock (the whole process of checking ownership + running), so it's in the node's data.

* The old owner accepts a moving key only **before** its `BEGIN` (beginning of migration - freezes the key), and the copy happens **after** it, so the copy includes every acknowledged write (includes the frozen values from the old owner to the new owner).

* The new owner runs nothing on the key until its **COMMIT**, which comes after the copy, so it always starts from the copied value.

* A refused write never ran, so resending it can't apply it twice.

The same order means **no key is served by two nodes at once**: the old owner stops at its `BEGIN`, and the new owner starts only at its `COMMIT`.

### How stale routers catch up

A router keeps its own copy of the ring and only updates it when it is told it's wrong:

* On `-NOTOWNER <epoch>` with a newer epoch than its own, it fetches the ring from the coordinator and retries. Otherwise it waits briefly and retries.

* If a node can't be reached (for example, it was removed and shut down while the router was paused), it fetches the ring and retries, but only if the command never reached the node or that node is no longer a member. A removed node owns nothing, so it can only have refused the command.

The router retries until it gets a real answer (a reply other than `-NOTOWNER`).

### Internal Messages 
Messaging between the nodes are `RESP` commands so it can inspected by `redis-cli`, however, the routers can only forward commands we support (e.g. `GET`. `SET`), so clients cannot forward internal commands through them. 

## Experiments 
All four experiments are reproducible with `scripts/run-experiments.sh`. Raw numbers and plots can be found in `results/`. Measured on a MacBook, with the
benchmark, routers and nodes all on the same machine.

### Balance
How evenly 1,000,000 keys spread over 4 nodes, as the fullest node's share divided by the average (its key count divided by the fair share of 250,000 where `1.00 = perfectly even`), over 20 different rings:

| Vnodes per Node | Average Ring | Worst Ring |
|---|---|---|
| 1 | 2.00 | 2.91 |
| 10 | 1.39 | 1.77 |
| **100** (default) | **1.11** | 1.30 |
| 1000 | 1.04 | 1.07 |

With one position per node, the gaps between nodes are random, so one node typically holds twice its fair share. More virtual nodes average the gaps out. 100 (the default) keeps every node within about 11% of even, and is not exhaustive to build and search over.

![Balance of Keys on Nodes](./micro_redis_cluster/results/balance.png)

### Movement
When a node joins a cluster of N nodes, it should end up with its fair share: $\frac{1}{N+1}$ of the keys. So, at least that many keys have to move onto it.

| Change | Ideal (minimum) | Result | `hash mod N` |
|---|---|---|---|
| add: 3 → 4 nodes | 25.0% | **25.2%** | 75.0% |
| add: 10 → 11 nodes | 9.1% | **8.5%** | 90.9% |
| remove: 4 → 3 nodes | 25.0% | **25.3%** | 75.0% |

The ring moves almost the same as the minimum, and only to or from the node that joins or leaves (keys do not shuffle between other segments and nodes). With `hash mod N`, changing N changes the owner of most keys, so it has a lot of movement. 

![Fraction of keys moved when adding a node](./micro_redis_cluster/results/movement.png)

### Latency During Migration
**Setup:** There are 200,000 keys stored and 32 clients through two routers, each sending one request at a time as fast as it can. Then a fourth node was added. The change moved 59,699 keys (29.8%) and took 150 ms.

Since it is known in advance which keys would move, half the clients used only those keys and half used only keys that stayed put. That way a client never waits behind a moving key and each group's own latency is seen.

**How to read the table:** p50 is the typical request (half are faster), p99
is a slow request (only 1 in 100 is slower), and max is the slowest one.
"During" means the request overlapped the 150 ms the change took.

| Keys | Requests | p50 | p99 | Max |
|---|---|---|---|---|
| not moving, before the change | 273,395 | 0.29 ms | 0.49 ms | 28.7 ms |
| **not moving, during the change** | 12,795 | **0.16 ms** | **0.51 ms** | 3.6 ms |
| moving, before the change | 275,626 | 0.29 ms | 0.47 ms | 12.1 ms |
| **moving, during the change** | 1,046 | 0.20 ms | **136.6 ms** | **137.2 ms** |

![Throughput and latency around an add-node](./micro_redis_cluster/results/latency.png)

During the 150 ms the node was being added, requests on moving keys waited until their data had been copied (so no requests were being completed), while requests on keys that weren't moving carried on as usual, and even ran faster.

### Router Overhead
**Setup:** `redis-benchmark` sent `SET` and `GET` requests
(`-t set,get -d 100 -r 100000`), first straight to a single standalone node with no cluster, then through a router in front of the 3-node cluster. It was tried with 1 client (one request at a time, so it measures latency) and 50 clients (many at once, so it measures maximum throughput). `SET` and `GET` are averaged.

| Clients | Straight to a Node | Through a Router | % of Direct Speed | Typical Latency (p50) |
|---|---|---|---|---|
| 1 | 64,100 req/s | 30,300 req/s | **47%** | 0.015 ms → 0.031 ms |
| 50 | 256,700 req/s | 111,700 req/s | **44%** | 0.10 ms → 0.34 ms |

Going through a router roughly halves throughput (price of having an extra hop). It takes around twice the network trips, so with one client each request takes twice as long (0.015 → 0.031 ms) and half as many fit in a second. With 50 clients the speed is slightly less, because it also reads and re-sends every request and, in this test, shares the same machine with the nodes and the benchmark. 

The way to get more throughput is to run more routers: they don't depend on each other, only on the ring.

![Router-Overhead](./micro_redis_cluster/results/router-overhead.png)

## What AI Got Wrong

1. **Assuming a removed node keeps running**

    * **What the AI designed:** when a router's ring is out of date, it sends
      a request to the wrong node. That node replies saying it is not the owner (`-NOTOWNER`),
      and the router uses that reply to fetch the new ring and try again. This only works if the wrong node is still running to reply.

    * **Why it was wrong:** a removed node isn't always running. `mrc-check` shuts it down as soon as `remove-node` finishes. A router that still had the old ring then tried to reach a node that no longer existed, got "connection refused", and passed that error on to the client.

    * **How I caught it:** When I stress tested by adding and removing a node every 1.5 seconds (`mrc-check --repeat`), it failed with **112 errors**, all `connection refused`.

     * **Fix:** if a node can't be reached, the router fetches the latest ring, which no longer contains the removed node, and sends the request to the key's new owner instead. Before resending, it checks that the request can't already have been applied, so a write is never done twice.

    If neither is true (a node that's still a member went silent after eceiving the request), the router returns an error instead.

3. **A Starting Script that Uses an Occupied Port**
    
    * **What the AI wrote:** the start script waited until something answered on each port and took that as proof the process had started. The router also opened its port *before* fetching the ring from the coordinator, with no time limit on fetching it.
    
    * **Why it was wrong:** on macOS, **AirPlay Receiver uses port 7000**, the coordinator's original port. The coordinator failed to start, but AirPlay answered the port check, so the script printed "cluster is up". The routers then waited forever for AirPlay to send a ring.
    
    * **How I caught it:** on my Mac, `redis-cli -p 6379 SET hello world` hung right after the script said the cluster was up. `run/coordinator.log` showed "address in use", and `lsof` showed AirPlay on port 7000.
    
    * **Fix:** the scripts now check that each port is *free* before starting and say which program holds it if it is not free. Routers fetch the ring *before* opening their port, giving up after a time limit, and the coordinator moved to port `7400`.