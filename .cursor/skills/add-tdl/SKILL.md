---
name: add-tdl
description: >-
  Add or modify a technical decision log (TDL) entry in technical_decision_log/ and keep the decision summary in
  .gemini/styleguide.md in sync. Use when the user asks to add, write, record, update, or reverse a technical
  decision, TDL, or architecture decision.
---

# Add or Modify a TDL

Technical decisions live in `technical_decision_log/`, one markdown file per decision.

## Add a new TDL

1. Find the highest existing number in `technical_decision_log/TDL-*.md` and use the next one, zero-padded to four
   digits, e.g. `TDL-0008`.
2. Copy `technical_decision_log/TEMPLATE.md` to `technical_decision_log/TDL-XXXX-short-title.md`, using a short
   kebab-case title.
3. Fill in the template:
   - `# TDL-XXXX: Short Title` and `**Date:** YYYY-MM-DD` (today's date).
   - `## What`: the context and the problem.
   - `## Decision`: what we decided, stated as concrete, checkable rules.
   - `## Why`: the reasons for the decision.

## Modify an existing TDL

Edit the file in place. If a decision is reversed or replaced, say so in the old TDL and reference the new one.

## Update the Gemini style guide (required)

Gemini Code Assist cannot read `technical_decision_log/` during PR reviews. It only sees the PR diff and
`.gemini/styleguide.md`. The `## Technical Decision Log` section in `.gemini/styleguide.md` therefore has a summary
of every TDL.

For **every new or modified TDL**, update that summary in the same PR:

- **New TDL**: add a bullet in number order: `- **TDL-XXXX, Short title**: <summary>`.
- **Modified TDL**: update its bullet so it matches the decision.
- **Reversed or replaced TDL**: remove or rewrite its bullet so Gemini does not enforce an outdated rule.

Summarize the `Decision` section only, as rules a reviewer can check against a diff. Leave out the background and
reasons. Keep lines at most 120 characters, and indent continuation lines by two spaces.

## Verify

```bash
uv run pre-commit run markdownlint --files .gemini/styleguide.md technical_decision_log/TDL-XXXX-short-title.md
```
