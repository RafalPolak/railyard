## What changes, and why

## How it was checked

- [ ] `just lint` and `just test`, with a test that fails without this change
- [ ] `just e2e`, if data takes another way or a job behaves differently
- [ ] Repeating it is harmless: every task can run twice

## What else has to know

- [ ] `docs/dags`, runbooks and `docs/PLAN.md` still tell the truth
- [ ] A new ADR, if a decision has changed
- [ ] `CHANGELOG.md`, if somebody who uses Railyard will notice
- [ ] New settings are in `.env.example`, and `just init` is mentioned
