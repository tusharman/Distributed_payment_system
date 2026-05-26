# Technical Architect Agent

This folder contains a lightweight agent spec and a small runner to produce an automated repo review.

Files
- `technical-architect.agent.md` — agent behavior, checklist, and reporting format
- `run-review.js` — Node script that scans the repo for key patterns and writes `agents/repo-review.md`

Run the review

```bash
cd /Users/tusharmand/Documents/Payment-System
node agents/run-review.js
# view the generated file
less agents/repo-review.md
```

Notes
- The runner is intentionally simple and safe — it reads the repository and runs local search commands only.
- Use the agent spec (`technical-architect.agent.md`) to instruct an LLM-based or human reviewer on the checklist and desired outputs.

Next steps (optional)
- Add an NPM script in root `package.json` for `npm run review` to call the script
- Hook the runner into CI to generate an architecture report on PRs
- Expand the runner with static analysis (SonarQube, SpotBugs, ESLint) and infra checks (terraform validate, helm lint)
