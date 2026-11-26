# 01 — Audit of the existing code (Oct 2026)

## What was in the folder
An LLM-generated TypeScript monorepo, about 3 months old, called "Nexus":

| Part | What it did |
|---|---|
| `apps/web` | Next.js dashboard with a chat panel |
| `services/gateway` | Express API that routed chat questions to tools, through Gemini function calling or a keyword router |
| `services/mcp-servers` | 4 MCP servers (library, dining, events, academics) that served **hard-coded arrays** |
| `packages/shared` | Shared TS types |

## Decision: removed all of it
Backup kept outside the repo: `.gemini/antigravity-ide/brain/<conversation>/scratch/legacy_ts_backup.zip`.

| Reason | Detail |
|---|---|
| Wrong problem | It's a chat-over-static-JSON demo. No streaming, ETL, storage, modeling, or orchestration, so it does nothing for the data-engineering gap. |
| Wrong stack | Next.js and Node conflict with the decided Python stack. A Next.js frontend was explicitly dropped. |
| No real data path | `data.ts` holds about 30 hand-written objects. "Live" really meant "read from an in-memory array". |
| Bugs and smells found | `mapSchemaType` maps any array type to `NUMBER`. `/api/dashboard` hard-codes `fromDate: "2026-06-15"`. Deadlines and notices are told apart by duck typing (`item.date` vs `item.priority`). It uses the deprecated `@google/generative-ai` SDK. |
| Can't defend it | You couldn't explain it line by line, and it contains no measurable numbers. |

**Kept as ideas only (no code):** the four campus domains (library, dining/mess, events, academics). The simulator's footfall, mess-feedback and event-registration streams descend from them.

## Interview angle
"I started from an old prototype, judged that it didn't serve the goal, and rebuilt instead of patching." That's a fair story to tell, and it's true. Don't claim the old code as part of this project.
