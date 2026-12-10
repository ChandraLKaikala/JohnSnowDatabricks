# DrugSafety360 demo walkthrough

1. Open **Jobs & Pipelines → drugsafety360_refresh**. Show Bronze, Silver, Gold, quality, and maintenance in order. The Marketplace schedule is paused and its authorization parameter defaults to false. Use the run history to show the graph without starting provider processing.
2. Open the synthetic change intelligence dashboard definition in [synthetic](../synthetic). Start with a publication ID, compare the previous and current references, then inspect additions and removals. The dashboard and the optional publisher are isolated from the Marketplace source.
3. Open the [synthetic publication runbook](SYNTHETIC_PUBLICATION.md) to explain receipts, rollback and recovery, then the [data dictionary](DATA_DICTIONARY.md) for the source and mart grains.
4. Close with the release evidence. [Core bundle deployment](DATABRICKS_CI_CD.md) configures the existing job. [Dashboard setup](DEPLOYMENT_GUIDE.md) handles the draft and publish steps independently. This project has no Genie deployment.

Reference associations describe source content. They cannot establish clinical incidence, causality or individual patient risk. The dashboard draft and any published revision must be verified separately.
