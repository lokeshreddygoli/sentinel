# Documentation

```
Follow .cursor/rules/sentinel.md

Generate documentation for:
<milestone / module / phase just completed>

Include
• README section for this module (what it does, how it fits into
  Arbiter/Tollgate)
• Architecture notes (only what changed or was added this milestone)
• Sequence diagram (mermaid) if this milestone involves a multi-step
  flow (e.g. a gRPC call, a gossip round, a policy push)
• Failure scenarios this module handles and how
• Tradeoffs made and why (tie back to the project context's locked-in
  decisions where relevant)
• API documentation for any new public function/endpoint/proto message
• A short usage example

Keep it scoped to this milestone — don't regenerate documentation for
parts of the system that didn't change.
```
