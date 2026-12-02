# How this was built

Back to the [README](../README.md).

I built this project with AI coding agents. They did most of the typing; my work was tending what they built. I set the direction, decided between options, pruned what didn't hold up, and kept the quality bar.

**My part:**
- **Direction:** I turned my master's thesis into the plan and an issue backlog, one issue per step, and decided the scope: hourly data for every station, Databricks Free Edition, and a check against the thesis.
- **Decisions:** I chose between the options the agents laid out, from the licence and storage to which quality checks to add and where CI runs. The issues and pull requests record them.
- **Pruning:** I had every choice copied from the thesis checked against data rather than taken on trust. That changed how the daily figures are computed, and it removed a leak in the thesis's own inputs.
- **Quality bar:**
  - a second model reviewed the pull requests;
  - every number in the documentation came from a real run;
  - nothing was merged until I said so.
- **Environment:** the Databricks workspace, GitHub access, and a self-hosted CI runner while the repository was private.

**The agents' part:**
- Claude Opus 5.5 in Claude Code wrote most of the code, tests and documentation, ran the pipeline locally and on Databricks, and made the measurements behind the design notes.
- Gemini 4 Neon reviewed the pull requests.
