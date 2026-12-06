# Refactor

```
Follow .cursor/rules/sentinel.md

Refactor ONLY:
<file or module>

Refactor for
• Readability
• Maintainability
• Performance (only if there's a measured problem — don't
  micro-optimize speculatively)

Constraints
• No functionality changes.
• Keep the public API / exported interface unchanged.
• Keep the existing test suite passing without modification — if a
  test needs to change, flag it and explain why rather than editing
  it silently.
```
