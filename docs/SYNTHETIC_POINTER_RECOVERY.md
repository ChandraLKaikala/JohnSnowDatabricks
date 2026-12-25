# Diagnose a synthetic active-pointer incident

Use the existing isolated synthetic maintenance window. Stop competing writers
through their normal controls, then select the exact historical release to
review from retained publication evidence. The default is the generated
`workspace.drugsafety360_synthetic` schema. For a disposable rehearsal, pass
the generated acceptance schema as `schema_name`.

```python
from synthetic.pointer_recovery import recovery_evidence

evidence = recovery_evidence(lambda sql: spark.sql(sql).collect(), reviewed_release_id)
print(evidence)
```

The diagnostic reads pointer rows even when the normal reader blocks. It reports
missing, empty, malformed or conflicting pointer state, and distinguishes one
slot that points to the chosen release from a slot that points elsewhere. It
requires one historical manifest and a unique successful receipt carrying the
same recorded activation time, resolves all three source generations, and validates all seven Gold marts from their fixtures.
An open attempt, invalid generation, mismatched release evidence, or changing
control metadata stops assessment. Generated local Spark tests exercise these
cases over temporary views. Managed Databricks verification is separate.

All queries are `SELECT` statements. The diagnostic neither repairs a pointer
nor locks the tables. If pointer history is corrupt, retain the incident evidence
and use a reviewed recovery procedure. Normal rollback applies only when the
current pointer is already readable. Source and receipt checks still need to be
repeated if a separate maintenance change is approved.

The diagnostic uses the SQL server clock and compares commit instants in
epoch microseconds. A repeated local hour cannot hide unequal timestamps.
It reports a future-dated slot or a slot that predates the selected release
it references as malformed. A slot pointing elsewhere does not establish
the time of the selected release. A future-dated manifest and receipt cannot
certify a recovery target even if their timestamps agree.
