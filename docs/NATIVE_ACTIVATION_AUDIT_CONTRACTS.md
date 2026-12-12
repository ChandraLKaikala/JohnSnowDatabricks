# Native activation and audit contracts

Synthetic publication refuses nonfinite manifest JSON and reused generation IDs. Active pointers and receipts require complete row evidence, known statuses and valid manifest identities. Delta mutation acknowledgements must be exact integers. Nonactivation receipt changes are bound to the prior manifest and a single receipt; activation requires one active pointer, one started receipt bound to that prior manifest, and an unused release ID. After a lost acknowledgement, recovery requires one historical manifest and one successful receipt whose IDs and serialized contents match the attempted write. A later release may already be active. A no-op rollback rereads its baseline.

Workspace inventory requires a canonical user-home root and marks malformed/nested paths, duplicate children and unreadable folders as incomplete. Dashboard pinning validates dataset/query representations and rejects duplicate JSON keys, symlinks and observed concurrent changes. The final local replacement is still not an interprocess compare-and-swap.

Synthetic rollback verifies that the retained manifest identifies itself and that its only successful receipt has a valid attempt ID, a timestamp and the same generated scenario. The exact historical SQL read was tested with generated Spark rows. Malformed evidence cannot start a rollback, and valid evidence still restores seven validated marts.

These are offline checks; the changed Delta MERGE/UPDATE and workspace API behavior require isolated native acceptance. No provider grant, production data access, live dashboard repin, retention execution or workspace modification was performed.
