# Target Allocator

User-facing documentation has moved to [`docs/target-allocator/`](../../docs/target-allocator/README.md).

This directory contains the Target Allocator's source code. See the parent project's [CONTRIBUTING.md](../../CONTRIBUTING.md) for developer setup.

## Weighted allocation strategy (fork)

`allocation_strategy: weighted` balances targets by their size (samples per scrape) instead of
their count. It needs collectors that report per-target sample counts; without them it assigns by
count, like `least-weighted`.

### Contract with collectors

- Every target served on `/jobs/<job>/targets` carries the label `__meta_allocator_target_id`, a
  stable id for the target (all strategies). It is a meta label, so it does not change the target
  hash or its assignment.
- Each collector pod serves `GET http://<pod IP>:<weights_port><weights_path>`:

  ```json
  {"collector_id":"<pod name>","targets":[{"id":"<__meta_allocator_target_id>","job":"<job>","samples":12345,"series":12000,"up":true}]}
  ```

  Targets not scraped yet are left out. A response whose `collector_id` is not the polled pod is ignored.

### Configuration

Top-level `weighted` section; every key is optional and the values below are the defaults.

```yaml
allocation_strategy: weighted
weighted:
  weights_port: 8429
  weights_path: /api/v1/allocator/weights
  poll_interval: 60s
  poll_timeout: 10s             # per collector request, capped at poll_interval
  rebalance_threshold: 0.2      # act only if a collector is this far above (or below) its fair share
  max_moves_per_interval: 5     # cap on targets moved per poll
  min_move_interval: 10m        # a moved target is not moved again within this
```

### Behavior

- Weight of a target: the largest `samples` value from its last 3 polls with `up: true`. A target
  never reported weighs the median of its job, else the median of all targets, else 1.
- New targets go to the collector with the lowest total weight. Ties are broken by a hash of the
  target and collector name. A target already scraped by a live collector (per the last poll) stays there.
- On the first successful poll, targets are moved to the collector that already scrapes them, so an
  allocator restart does not reshuffle collectors.
- After each poll the allocator moves targets only when a collector is more than
  `rebalance_threshold` above its fair share, or one is that far below it (for example a new
  collector). The fair share is the mean load, with targets heavier than the mean counted as owning a
  collector each. Each move takes one target with a reported weight from the most loaded collector to
  the least loaded one, and only if that lowers the larger of the two loads. Moves stop at
  `max_moves_per_interval`, and a target moved within `min_move_interval` is not moved again.
- A removed collector's targets are placed by weight; no other target moves. A new collector moves
  nothing on its own; later polls fill it toward the fair share.
- If no collector serves weights, all targets weigh 1: placement is by count and nothing is moved.
  This is logged once.

Metrics: `opentelemetry_allocator_collector_weight` (per collector), `opentelemetry_allocator_weighted_moves`
(by `reason`: `adopt`, `rejoin` or `rebalance`), `opentelemetry_allocator_weight_poll_errors` (per collector) and
`opentelemetry_allocator_targets_unknown_weight`.

## Startup

Until the first discovered targets are allocated and the first collector set is known, `/readyz`,
`/scrape_configs` and `/jobs/<job>/targets` answer `503`, so clients keep their current targets
instead of receiving an empty list. With no scrape jobs, only the collector set is waited for.
With `allocation_strategy: weighted` the gate also waits until discovery has reported every target
the collectors said they scrape in the first weight poll, or two `poll_interval`s, whichever comes
first: discovery providers report one after another, and a partial first allocation would make
collectors drop targets until the rest arrive.

## Debug UI

Open `http://<allocator>:8080/debug/ui/` in a browser. It uses the same design as the vmagent-rs
debugger: left navigation, cards and paged tables, blue for healthy, vermillion with a `✕` or `◆`
only for a failing weight poll, `▲` for warnings, and `≈` with a dotted underline for estimated
weights. It is read-only and loads nothing from outside the allocator.

| View | Answers |
| --- | --- |
| Overview | Strategy and settings, readiness gate, collectors / jobs / targets, per-collector targets and weight with the fair share, max/mean, unknown weights, last weight poll, recent moves |
| Collectors | Pod IP, node, targets, weight, share, distance to the fair share, weight poll status and last error; one collector's jobs and heaviest targets |
| Targets | All targets, paged on the server, sorted and filtered by job, collector, text, unknown weight or recent move |
| Target | Why the target is on its collector: last move with the loads at decision time, weight and its last polls, balance of its collector, `min_move_interval` pin |
| Jobs | Targets, weight and spread per job; a job's scrape config with secrets redacted |
| Same address | Targets that share one `host:port` and how they spread over collectors; groups of 3 or more that are uneven are flagged |
| Moves | The last 1,000 reassignments (adopt, rejoin, rebalance, collector added, collector removed) with totals since start |

Strategies other than `weighted` show weights as "not measured".

Browsers (`Accept: text/html`) that open `/`, `/debug/*`, `/jobs` or `/scrape_configs` are
redirected to the equivalent view. Other clients get the same responses as before, including the
`503` startup gate. The UI reads JSON from `/api/v1/debug/` (`status`, `collectors`, `collector`,
`targets`, `target`, `jobs`, `job`, `groups`, `moves`, `scrape_configs`); scrape configs there are
always redacted, also when `/scrape_configs` serves secrets.

To run the UI over a populated allocator (2,400 targets, 9-10 collectors, one failing weight poll):

```sh
TA_UI_DEV_ADDR=127.0.0.1:39431 go test -run TestUIDevServer -timeout 0 ./cmd/otel-allocator/internal/allocation/
```

![Overview](docs/img/debug-ui-overview.jpg)
![Target](docs/img/debug-ui-target.jpg)
![Same address](docs/img/debug-ui-groups.jpg)
![Moves](docs/img/debug-ui-moves.jpg)
