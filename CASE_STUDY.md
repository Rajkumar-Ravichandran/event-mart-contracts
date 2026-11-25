# Case study — contract before mart

**Incident:** Row 10 has `duration_sec = -1`. Ingest raises `contract failed`.

**Fix:** Reject at gate, not in the dashboard.

**Skeptic:** “Pydantic is not a data catalog.”  
**Response:** Wave 2 proves **testable contracts**; catalog integration is wave 3.