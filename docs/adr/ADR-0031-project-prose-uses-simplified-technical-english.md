# ADR-0031: Write project prose in Simplified Technical English

## Status

Accepted (retroactive)

## Summary

PgQueuer uses ASD-STE100 Simplified Technical English for project prose.
Ordinary plain English leaves word choice and sentence structure to each
writer. A shared standard makes instructions easier to read, but adds
editing effort.

## Context

ADR-0000 specifies STE for decision records. The project has adopted STE
for other prose, but its scope needs a record.

## Decision

Use ASD-STE100 for new and changed English prose in documentation, comments,
docstrings, PR descriptions, and commit messages.

Follow the standard's writing rules and dictionary, including its rules
for technical names and technical verbs. Short sentences alone do not
establish compliance.

Keep code, identifiers, commands, URLs, literal error messages, and quoted
source text unchanged. Keep required template headings and Conventional
Commit syntax.

Apply the standard during normal edits. Existing text does not need a
separate project-wide rewrite.

## Consequences

Consistent terms reduce ambiguity for readers. Authors must learn the
rules and check word usage. Concise prose must still preserve technical
detail.

## Alternatives considered

Ordinary plain English needs less training, but has no shared vocabulary
or writing rules.

A subset of STE rules is easier to apply, but leaves reviewers to choose
which rules matter.

## Not covered by this ADR

This record does not choose validation software or change API names or PR
templates. It does not claim that all existing prose complies with STE.

## Revisit when

Review this decision if the standard makes technical explanations unclear
or its editing cost exceeds its benefit.

## References

- [ASD-STE100: official standard and maintenance group](https://asd-ste100.org/)
- [ADR-0000: Record each design decision in one short ADR](ADR-0000-record-each-decision-in-one-short-adr.md)
