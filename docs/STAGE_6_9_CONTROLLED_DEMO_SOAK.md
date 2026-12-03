# Stage 6.9 — Continuous Controlled Demo Readiness Soak

**Status:** Retry hardening committed. The next main-branch run must complete all 30 measured samples; the prior run completed 21/30 before a transient HTTP 502, with all 21 completed samples passing. GET requests now retry transient 429/5xx and network timeouts (up to six attempts); state-changing POST requests are deliberately not retried. No execution orders were submitted in the prior run.
