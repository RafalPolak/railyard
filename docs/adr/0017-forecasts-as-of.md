# 0017. Forecasts read the lake as it was, and let wagons compete for trains

**Status:** accepted, 2026-12-26 (Phase 5)

## Context
`ry14` forecasts when wagons arrive. Three questions came up: how can a forecast be repeated when the data has moved on, where
does a wagon want to go, and how good is a shortest path if everybody takes it?

## Decision
- **Two clocks.** `at` is the moment of the forecast: nothing reported later is used. `known_at` is the state of the lake: every
  table is read from the snapshot that was current then. Both default to the time of the run. The job finds the snapshots
  itself and names them in its result; a task of its own for that, as planned, would only start one more container.
- **Destinations come from consignment notes.** No feed had them, so the legacy database got the table `consignment`, which
  `ry10` loads.
- **Routes** come from a Connection Scan over the timetable (`planner`, pure Scala). It is compared with an exhaustive search on
  thousands of random networks.
- **Wagons compete.** They are handled in the order in which they are ready, and a train that is full takes nobody else. With
  unlimited trains 26 % of the forecasts named the wrong train. With capacity it is 15 %.
- **What yards and trains can do is learned** from the last thirty days: time from arrival to classification, how long before
  departure a train is made up, and the longest train seen. Nobody has to maintain these numbers.

## Consequences
- A run can be repeated for seven days, until snapshots expire (`ry17`).
- The allocation runs on the driver, because each wagon depends on those before it. A few thousand wagons take a second or two.
- What nobody can know stays wrong: trains that are cancelled later, and dispatchers who hold a train.
