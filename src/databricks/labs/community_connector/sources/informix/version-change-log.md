# `informix` connector version history

Newest releases first. Versions match `version` in `sources/informix/pyproject.toml`. See CONTRIBUTING.md (Versioning) for when to bump and how to write an entry.

## 0.1.2 — 2026-11-29 - PATCH

### Changes
- Pipelines install the connector's prebuilt wheel, and the merged source file is no longer trimmed to fit the pickled-source size limit.
- The wheel has been rebuilt in place at 0.1.2 with every later connector fix on the `informix` branch.
- Built against framework 0.2.0, which brings its data-loss fixes: a replayed micro-batch no longer leaves a gap, the delete stream always reads deletes, and binary and large integer values are no longer corrupted.

### Compatibility
- With framework 0.2.0, a CDC table's delete flow always reads through the simple stream reader, which calls `read_table_deletes`. The upsert flow keeps the partitioned reader.
- No configuration change.

### Upgrade instructions
- A pipeline that lists the framework wheel by file path must point at `wheelhouse/_framework/lakeflow_community_connectors-0.2.0-py3-none-any.whl`. The 0.1.0 wheel is gone.

### Rollback
- Safe. Rolling back brings back the framework issues listed above.

## 0.1.1 — 2026-11-29 - PATCH

### Changes
- A printed partition shows no source rows.
- Listed table names lose their CHAR padding.

### Compatibility
- No configuration change.

## 0.1.0 — 2026-08-17 - INITIAL

### Changes
- First version: a pure-Python Informix CDC connector.
