# Taste

## Workflow

- Do not write ad-hoc scripts to fetch or inspect external code (e.g. curl/python one-liners against GitHub); ask the user first and they will clone the repo locally instead. External repos they clone live under `.tmp/` in the project. Confidence: 0.9
- When investigating a bug, work from the code as it currently stands rather than digging through git history/commits; don't assume it's a regression unless the user says so. Confidence: 0.75
