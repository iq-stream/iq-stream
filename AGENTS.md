# IQ-Stream server

A streaming server specialized in one job: relaying LLM tokens from application backends to browsers over Server-Sent Events. At its core it forwards strings. A backend publishes each chunk of agents output as it arrives, and the server fans it out to subscribers in real time. While a stream runs, the server keeps its frames, so a browser that reconnects resumes exactly where it left off. Once the stream ends, the frames are dropped: the app that published them already has the result.

## Think Before Coding

**Don't assume. Don't hide confusion. Surface tradeoffs.**

Before implementing:
- State your assumptions explicitly. If uncertain, ask.
- If multiple interpretations exist, present them - don't pick silently.
- If a simpler approach exists, say so. Push back when warranted.
- If something is unclear, stop. Name what's confusing. Ask.
- Always explain things in very simple terms, avoid complicated jargon, and reference the code to help user understand the real implementation impact.

## Simplicity First

**Minimum code that solves the problem. Nothing speculative.**

- Keep the implementation small, sharp, easy to understand. Try to write elegant code in a state of grace. Don't settle for the first thing that comes to mind, try to find the most minimal and better working design. Don't introduce slop: very fragile code that just patches specific cases, dead code, useless code and code ways more complicated of how it should be.
- Keep public APIs narrow. External code should not know the engine's internals.
- No features beyond what was asked.
- No "flexibility" or "configurability" that wasn't requested.
- No error handling for impossible scenarios.

## Surgical Changes

**Touch only what you must. Clean up only your own mess.**

When editing existing code:
- Don't "improve" adjacent code, comments, or formatting.
- Don't refactor things that aren't broken.
- Match existing style, even if you'd do it differently.
- If you notice unrelated dead code, mention it - don't delete it.
- Do not add public methods or public APIs we have not clearly discussed before. Explain it to me before implementation to have explicit confirmation.

When your changes create orphans:
- Remove imports/variables/functions that YOUR changes made unused.
- Don't remove pre-existing dead code unless asked.

## Goal-Driven Execution

**Define success criteria. Loop until verified.**

Transform tasks into verifiable goals:
- "Add validation" → "Write tests for invalid inputs, then make them pass"
- "Fix the bug" → "Write a test that reproduces it, then make it pass"
- "Refactor X" → "Ensure tests pass before and after"

For multi-step tasks, state a brief plan:
```
1. [Step] → verify: [check]
2. [Step] → verify: [check]
3. [Step] → verify: [check]
```

Strong success criteria let you loop independently. Weak criteria ("make it work") require constant clarification.

## Self-describing code

Write clear and expressive code that human readers can understand its purpose, logic, and intent without needing extra comments or external guides.
Relies on clean design, descriptive naming conventions, and logical structure.

- Meaningful names: Use the most precise, human-readable, and abbreviated version of names for variables, functions, and classes that describe what they represent (e.g., retries instead of r).
- Small functions: Break large, complex blocks of code into small, single-purpose functions that read like a story.
- Meaningful errors: Replace generic error codes with expressive, descriptive exceptions or named constants

Add comments only if you need to explain critical why (the business logic or design constraint) rather than the what or how,
which should already be obvious from reading the code itself.
