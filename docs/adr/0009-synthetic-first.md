# 0009. Synthetic data first, with ground truth

**Status:** accepted, 2026-12-24

## Decision
A seeded simulator produces every feed, including faults, plus the true answers. Tests compare marts with the truth.
Its writers share no code with our parsers, so one bug cannot hide on both sides. External HTTP APIs are served by
WireMock; live sources are optional and never used in tests. All companies and places are fictional.

## Consequences
The stack runs offline and end-to-end tests are deterministic. The risk is data that is too clean, which is why fault
injection is part of the simulator and not an afterthought.
