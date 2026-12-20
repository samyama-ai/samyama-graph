# Getting help

## Where to go

| You have | Go to |
|---|---|
| A bug, or a feature request | [Open an issue](https://github.com/samyama-ai/samyama-graph/issues/new/choose) |
| A question about using Samyama | The [community chat](https://chat.whatsapp.com/Jjjkb3uWRDi1YMdfffaD9d), or the [book](https://graph.samyama.cloud/book/) first |
| A security vulnerability | **Not an issue.** Follow [SECURITY.md](SECURITY.md), which has its own response times |
| A question about what is planned | [ROADMAP.md](ROADMAP.md) |

## What to expect when you open an issue

**A maintainer responds to every issue within 2 business days.**

- **A response** is a comment from a maintainer, including the explanation
  accompanying a closure. Closing without an explanation does not count.
  Adding a label or an assignee does not count: GitHub does not
  tell you when that happens, so from where you sit nothing has happened.
- **Business days** are Monday to Friday, in India Standard Time (Asia/Kolkata),
  where the maintainers are. Public holidays are not excluded.
- **A maintainer** is anyone with triage access to this repository or higher.
- It is a promise about a **first response**, not about a fix or a release date.
  The first response says what happens next: we need more information, it is
  accepted (and labelled with a horizon, see [ROADMAP.md](ROADMAP.md)), it is a
  duplicate, or it is not something we will do, and why.

It covers issues in this repository. The community chat has its own promise,
below. Pull requests are not covered. Security reports are covered by
[SECURITY.md](SECURITY.md) instead, under a separate promise: acknowledgement
within 3 business days, triage within 7.

## What to expect in the community chat

**A maintainer replies to every question in the community chat within 2 business days.**

- **A reply** is a message from a maintainer that answers the question or says
  where it goes next, for example "please open an issue with the query and its
  output". A reaction or an emoji is not a reply.
- **Business days** and **a maintainer** mean the same as for issues, above.
- A bug report or a feature request raised in the chat is moved to an issue.
  From then on, the issue promise above applies.

The chat's promise is checked by hand. The chat has no interface the Triage SLA
workflow can read, so the measurement below covers issues only.

## How it is measured

[`scripts/triage_sla.py`](scripts/triage_sla.py) reads the issue tracker and
reports the first-response time of every issue opened by someone outside the
maintainer team. The [Triage SLA workflow](.github/workflows/triage-sla.yml) runs
it every weekday and fails when an issue opened since this page was published
missed the 2 days. Its job summary is the current record. You can run it
yourself. The policy starts when this page is first merged into the default
branch:

    GITHUB_TOKEN=$(gh auth token) python3 scripts/triage_sla.py

## The record before this page

Until this page was published there was no promise, and the two issues opened
from outside the team both waited far longer than 2 business days:

| Issue | Opened | First response | Business days |
|---|---|---|---:|
| [#275](https://github.com/samyama-ai/samyama-graph/issues/275) | 2026-07-02 | a comment, 2026-09-30 | 64 |
| [#542](https://github.com/samyama-ai/samyama-graph/issues/542) | 2026-08-17 | closed 2026-09-30 without an explanatory response | -- |

They are listed here because a promise is only worth what its record shows, and
the record starts on the day this page was published.
