# How this was built

Back to the [README](../README.md).

I built this project with AI coding agents. I set the direction and made the decisions; the agents wrote most of the code, tests and documentation and ran the pipeline. This page says who did what, so the commit history is no surprise.

## What I did

- **Planned the project.** I turned my master's thesis (next-day maximum temperature at one station, from FMI daily data) into a data-engineering plan: hourly data for every station, a lakehouse on Databricks Free Edition, and a check against the thesis data. The plan became the issue backlog in this repository, one issue per step.
- **Made the decisions.** The issues titled "Decision: …" record them: the code licence, whether to keep raw files in cloud storage, when to make the repository public, and the time budget. During the build I chose between the options the agents laid out, for example:
  - keeping elevation out of silver;
  - which quality flags to add;
  - running CI on my own runner;
  - keeping that runner for private repositories only.
- **Kept the thesis from being taken as gospel.** I asked for every choice that had copied the thesis to be checked against data. That check is why the daily values follow FMI's own windows, and why the feature table deviates from the thesis: its inputs had overlapped the value they predict.
- **Required reviews and verification.** I had a second model review the pull requests (12 of the 15), and required every number in the documentation to come from a real run. I decided when each pull request was ready to merge.
- **Provided the environment and access:** the Databricks Free Edition account, the GitHub token permissions, and the self-hosted CI runner in my homelab.

## What the AI did

- **Implementation:** Claude Opus 5.5, in Claude Code, wrote most of the code, tests and documentation. It also:
  - downloaded the data;
  - ran the pipeline locally and on Databricks;
  - deployed the job;
  - made the measurements behind the design notes.

  Its commits are marked `Co-Authored-By: Claude Opus 5.5`.
- **Review:** Gemini 4 Neon reviewed the pull requests read-only. Its findings were checked against the code before being fixed, and each pull request lists what changed after review.

## What to ask me about

Any of the decisions above, and the [design notes](design-notes.md) behind them, for example:
- why Spark for medium-sized data;
- how silver stays incremental;
- how the FMI windows were found;
- why the feature table deviates from the thesis.
