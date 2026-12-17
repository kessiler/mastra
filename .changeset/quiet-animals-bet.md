---
'@mastra/libsql': patch
---

Fixed workflow result and state updates blocking unrelated libSQL writes while a client reads and merges a run. Concurrent updates now retry against the latest stored run.
