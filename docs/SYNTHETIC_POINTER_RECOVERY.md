# Diagnose a synthetic active-pointer incident

Use the existing isolated synthetic maintenance window. Stop competing writers
through their normal controls, then select the exact historical release to
review from retained publication evidence. Run only against the generated
`workspace.drugsafety360_synthetic` schema.

```python
from synthetic.pointer_recovery import recovery_evidence

evidence = recovery_evidence(lambda sql: spark.sql(sql).collect(), reviewed_release_id)
print(evidence)
```

The diagnostic reads pointer rows even when the normal reader blocks. It reports
missing, empty, malformed or conflicting pointer state, and distinguishes one
slot that points to the chosen release from a slot that points elsewhere. It
requires one historical manifest and a unique successful receipt, resolves all
three source generations, and validates all seven Gold marts from their fixtures.
An open attempt, invalid generation or changing control evidence stops assessment.

All queries are `SELECT` statements. The diagnostic neither repairs a pointer
nor locks the tables. If pointer history is corrupt, retain the incident evidence
and use a reviewed recovery procedure. Normal rollback applies only when the
current pointer is already readable. Source and receipt checks still need to be
repeated if a separate maintenance change is approved.
