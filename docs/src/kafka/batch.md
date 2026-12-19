# Batch mode

Batch mode, one plan run per batch of records, is not available in this
version: a `[[kafka]]` section with `batch` is rejected when the server
starts.

## Making effects safe to repeat

Delivery is at least once, so a plan's effects must be safe to repeat; the
next version's page shows the patterns.
