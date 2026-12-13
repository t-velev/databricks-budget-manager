---
name: maintain-agents-md
description: How to create, review and update this project's AGENTS.md so it stays short, accurate and evergreen. Use this skill whenever the user asks to create, review, audit, trim or update AGENTS.md or the agent instructions; whenever a change renames or moves files, changes a process, or changes how the project is run or deployed and AGENTS.md might mention it; and whenever the user asks whether AGENTS.md is out of date. Use it even if the user only says something like "check the agent instructions" or "refresh the rules file".
---

# Maintaining AGENTS.md

AGENTS.md is read at the start of every session, so every line in it costs attention, and every stale line actively misleads the agent. The goal is a short file that stays true without constant editing.

The trick is to separate two kinds of content:

- **Rules** (safety boundaries, working style, conventions) change rarely. Keep them.
- **Descriptions** (file names, commands, versions, table names) change often. Don't copy them in; point to the file that is the source of truth instead.

## Ground rules (these come from AGENTS.md itself and always apply)

- Do not create, edit, rename or delete any file, and do not run any command, without the user's explicit approval for that specific action. Say which file you want to change and what the change is, then wait. In this skill, "propose" always means "show the exact text in chat".
- Before any update to AGENTS.md, show the user a diff-style comparison of the current and proposed versions, and change the file only after the user confirms it (see "Showing a diff before every update").
- Never open the off-limits files listed in AGENTS.md. Explore only with file view, list and search tools, not the terminal, unless the user approves otherwise.
- Never edit, reword, weaken or remove the "Permissions and boundaries" and "Off-limits files" sections. Only the user changes those. If you think they should change, say so in chat and explain why. This holds even when the user asks you to make the change: show the proposed wording in chat and let the user apply it themselves, because AGENTS.md says only the user edits those rules.
- If this skill and AGENTS.md ever conflict, AGENTS.md wins. Follow it, and tell the user about the conflict so they can fix the skill or the file.
- Some files may be unreadable to you because of ignore settings (for example a git-ignored config file). If you can't read a file that AGENTS.md points to, say so and ask the user. Never conclude that the pointer is wrong or that the file is missing just because you couldn't read it.
- The user is learning and wants to understand the work. For every proposed change, explain what drifted and why your wording is better, in a conversational way, and let the user decide. Don't just hand over a finished file.

## What belongs in AGENTS.md

Include, because an agent would behave wrongly or unsafely without it:

1. **How to work with the user** (their working style and learning goals)
2. **Project overview:** purpose and data flow at the layer level, in a few lines
3. **Where things live:** top-level folders and key files by role, with a pointer to the source of truth
4. **Coding conventions** that tooling doesn't enforce and an agent would otherwise guess wrong (standard import aliases, where code lives, the pattern to follow)
5. **Environments:** which target is safe to use and what is never to be touched
6. **Permissions and boundaries**
7. **Off-limits files**
8. **Temporary situations** (for example a file that is ignored on purpose for now), clearly marked as temporary with the condition for removing them

Leave out: file-by-file listings; function, table, column or job names; version numbers; counts; command lists that already exist in the README or config; secret scope or key names; the current state of tests; generic advice like "write clean code"; and anything an agent can learn from one look at a config file.

Run each candidate line through three questions:

1. Would the agent behave wrongly without it? If no, cut it.
2. Will it still be true in three months? If no, turn it into a pointer.
3. Can a pointer replace it? If yes, use the pointer.

## Writing style

- Describe a file by its purpose, and point to it: "`pyproject.toml` holds the formatter config", not a copy of the config.
- Use short imperative bullets, one idea each, and give a brief reason when a rule isn't obvious.
- Mark temporary notes as "Temporary note" and say when to remove them.
- Keep a "Last reviewed: YYYY-MM" line near the top.
- Aim for roughly 100 lines. If the file passes about 150, trim before adding anything.
- Never put secrets, credentials or real values from the off-limits files in AGENTS.md.

## Creating AGENTS.md (when it doesn't exist yet)

1. Check for existing instruction files (AGENTS.md, GEMINI.md, a `.agents/` folder). If any exist, stop and ask the user what to do instead of overwriting.
2. Explore with file tools: README, dependency and config files, bundle config, `.gitignore`, folder layout, and a few source files to see the conventions. Skip data files, `.git`, virtual environments, caches and `.ipynb` notebooks (their outputs can contain data; read paired `.py` files instead). Don't open off-limits files or other credential-like files.
3. **Before writing anything**, reply in chat with: what you understood about the project, an outline of the file, and a numbered list of questions about anything you couldn't verify. Ask instead of guessing. Wait for the user's answers and approval.
4. After approval, create only AGENTS.md, using the sections listed above.
5. Finish by listing every file and folder you opened, and confirm that AGENTS.md is the only file you created.

Skeleton to follow (adapt the content, keep the order):

```
# AGENTS.md
Last reviewed: YYYY-MM
(One note: this file is high-level; if it contradicts the repo, trust the repo,
tell the user, and propose an edit.)
## How to Work With the User
## Project Overview
## Where Things Live
## Coding Conventions
## Ignored Files        (temporary notes only)
## Environments
## Permissions and boundaries
## Off-limits files (secrets and local config)
```

## Showing a diff before every update

The user wants to see at a glance what will be removed and what will be added, so they can review quickly and decide with confidence. Every update to an existing AGENTS.md follows this routine, however small the change:

1. **Re-read the current file** right before showing the diff, because it may have changed since you last looked. Compare against what is actually on disk, not your memory of it.
2. **Show the diff in chat** as a fenced `diff` block. Mark removed lines with `-`, added lines with `+`, and show two or three unchanged lines around each change for context (they start with a space). Put an `@@ Section name @@` line before each group of changes so the user can see where in the file it happens. A changed line appears as a `-` line followed by its `+` replacement.
3. **Show everything that will change**, including the "Last reviewed" line if it will change. No hidden edits.
4. **Add a one-line summary and the why**, for example "2 lines removed, 1 added", followed by a short, human explanation of the reason for each change.
5. **Wait for explicit confirmation** ("yes", "go ahead", "apply it"). Silence, or approval of something else, is not confirmation. If the user wants adjustments, show a new diff and ask again.
6. **Apply exactly what was confirmed**, and nothing more. If the user confirms only some of the changes, apply only those. Afterwards, re-read the file and tell the user it matches the diff they approved.

Example of the format:

```diff
@@ Where Things Live @@
 - `src/` — Shared code used by the pipelines.
-- `pipelines/` — Entrypoints: extraction scripts and declarative pipeline definitions.
+- `pipelines/` — Entrypoints for extraction and pipeline definitions.
 - `notebooks/` — Ad-hoc use only; not part of the pipeline.

@@ Header @@
-Last reviewed: 2026-11
+Last reviewed: 2027-01
```

(Because bullet lines in the file start with `- `, a removed bullet looks like `-- ...`. That is normal diff notation: the first character is the diff marker.)

## Updating AGENTS.md

Check it when:

- a change (yours or the user's) renames or moves files, changes a process, changes how the project runs or deploys, or adds or removes an environment;
- you notice you acted on outdated information from the file;
- the user asks for a review, or it has been a month or two since "Last reviewed".

**After a change:**

1. Look for lines in AGENTS.md that mention what changed. If it only points to a source of truth (for example "see the bundle config"), usually no edit is needed, and you don't need to say anything. Speak up only when the change touches something AGENTS.md actually states, or when you're unsure whether it does.
2. If a line does mention it, ask first whether it could become a pointer, or be deleted, instead of being corrected. Prefer that: a corrected detail will go stale again.
3. Show the diff (see "Showing a diff before every update") with the reason for each change. Wait for the user's confirmation, then edit only AGENTS.md and only the lines shown in the diff.

**Periodic drift review (read-only):**

1. Read AGENTS.md and compare it against the repo using file tools. No commands, no off-limits files.
2. Report in groups: wrong or outdated; can no longer be verified (including anything you couldn't read, per the ground rules); missing but important (only what passes the three questions above); lines to trim or turn into pointers; temporary notes whose removal condition may now be met.
3. Show all proposed changes as one diff (see "Showing a diff before every update"), with the reason for each. Wait for the user's confirmation, then apply exactly the confirmed changes; the user may approve only some. Update "Last reviewed" only after a full review, and include that line in the diff.
4. If everything is fine, say so briefly. Don't invent changes to look useful.

## Things to avoid

- Don't change AGENTS.md as a side effect of another task. Propose it separately.
- Don't add new rules the user hasn't agreed to. A new rule is a proposal, with the reason attached.
- Don't widen the scope: if you notice other files that look outdated (README, config), mention it in chat and leave them alone.
- Don't restate the contents of AGENTS.md in other places, since two copies drift apart.
