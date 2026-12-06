# LLM Gateway: Design Document (v0.1)

Ishika Pattnaik (Bubbles) · Draft v0.1 · 4 December 2026

## 1. Overview

Organisations that use AI in several apps face the same problems: scattered provider keys, no cost visibility, no protection when a provider fails, and code changes whenever a model changes. The **LLM Gateway** is one middle service. Apps send their AI requests to it, and it checks, routes, protects and records them before calling the AI providers.

## 2. Goals and non-goals

**Goals**

- Show real system design: rate limiting, caching, failover, multi-tenancy, monitoring.
- Run fully free, on a laptop.
- Back every claim with test numbers.

**Non-goals (we will not build these)**

- Our own AI models or GPU hosting
- A paid or public service
- A full billing system
- Support for every provider (2 to 3 is enough)
- A fancy admin website (Grafana dashboards are enough)

## 3. Users

- **App developers (customers):** use one API and see only their own team's data.
- **Admin (me):** sees all teams, provider health and costs.
- **End users:** never see the gateway. Their app's server calls it.

## 4. Requirements

**Must have**

1. One standard request and answer format, including streaming.
2. Gateway API keys per team (stored as hashes).
3. Teams add their own provider keys (stored encrypted).
4. Rate limits per team, by requests and by tokens.
5. Routing by nickname (for example "tutor-fast") to a model or an ordered list of models.
6. Retries, timeouts and fallback to a backup provider.
7. Exact-match caching, separate for each team.
8. Cost and usage tracking per team and per model.
9. Metrics and dashboards.

**Stretch**

- Monthly budgets with alerts
- Semantic cache
- Personal-data removal before sending
- A/B routing between two models

**Quality targets (starting points, to confirm by testing)**

- The gateway adds only a small delay. We will measure it and report it.
- No team can slow down or see another team's data.
- If one provider fails, requests still succeed through the backup.
- Rate limits stay correct when several gateway copies run together.

## 5. How it works

A request travels like this:

1. A team's app server sends a request with its gateway key.
2. The gateway checks the key and finds the team.
3. It checks the rate limit and the budget.
4. It looks in the cache. If found, it answers at once.
5. It picks the model using the team's routing rules.
6. It calls the provider through that provider's **adapter**, with a timeout.
7. If the call fails, it retries or uses the backup.
8. It streams the answer back in the standard format.
9. In the background, it saves usage, cost and logs so the user does not wait.

**Main parts**

- **Gateway service** (the request path, kept fast)
- **Provider adapters** (translate to and from each provider)
- **Redis** (rate limits, cache, circuit breaker state)
- **PostgreSQL** (teams, keys, rules, usage totals)
- **Background worker** (processes usage and logs)
- **Prometheus and Grafana** (metrics and dashboards)
- **Fake provider** (for free testing)

## 6. Key design decisions

| Decision | Choice | Why |
| --- | --- | --- |
| Keys | Teams bring their own provider keys | No cost or billing risk for me |
| Request path | Keep it fast, move logging to the background | Users should not wait for record keeping |
| Shared state | Gateway copies store nothing; Redis and Postgres hold it | Lets us run many copies |
| Rate limiting | Token bucket, in Redis | Allows small bursts, easy to explain |
| Caching | Exact match first, per team | Safe and simple; semantic cache comes later |
| Routing | Nicknames mapped to models | Changing a model needs no app code change |
| Prompt storage | Not stored by default | Protects private student data |

## 7. Failure handling

- **Provider slow or down:** timeouts, retries with backoff, then fallback.
- **Repeated failures:** a circuit breaker pauses that provider briefly.
- **Redis down:** decide a clear rule (for example, allow requests with a safe default limit) and document it.
- **Stream breaks midway:** do not silently repeat; return a clear error.
- **One team floods the system:** only that team gets limited.

## 8. Security and privacy

- Gateway keys are stored as hashes. Provider keys are stored encrypted.
- Real keys live only in environment files that are never pushed to GitHub.
- Strict separation between teams, especially in the cache and logs.
- Logs store numbers (tokens, cost, time, status), not full prompts.
- Admin access is separate and not exposed publicly.

## 9. Tech stack (all free)

Python with FastAPI, Redis, PostgreSQL, Docker Compose, Prometheus, Grafana, Locust or k6, GitHub Actions, OBS for recording.

## 10. Testing and proof

All load tests use the fake provider. We will report:

- Added delay of the gateway
- Requests per second, with one and with several copies
- Savings from the cache
- Behavior when a provider fails
- Fairness when one team floods the system
- Correctness of rate limits under heavy load
- Laptop hardware used for every number

## 11. Build phases

1. **Basic proxy:** one provider, API key check, streaming, fake provider, Docker.
2. **Many providers and routing:** common format, second provider, nicknames.
3. **Protection:** rate limits, timeouts, retries, circuit breaker, fallback.
4. **Money and speed:** cache, usage tracking, budgets.
5. **Visibility:** metrics, dashboards, alerts.
6. **Proof:** load tests, write-up, README, demo video.
7. **Stretch goals** only if time allows.

## 12. Risks

- **Free provider limits change.** Mitigation: rely on the fake provider; check limits before demos.
- **Exams reduce time.** Mitigation: each phase ends with something working.
- **Scope grows.** Mitigation: the non-goals list above.
- **Similar tools already exist.** Mitigation: be open about it, and focus on tests, multi-tenancy and clear design reasoning.

## 13. Open questions

- Which two free providers will we use?
- Python only, or a faster language for the core later?
- How long should detailed logs be kept?
- What happens when Redis is unavailable?

## Decisions log

Note here what changed and why as you build. This helps in interviews.
