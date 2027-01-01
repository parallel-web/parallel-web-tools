# Resume an enrichment download

Use `parallel-cli enrich resume` to download a **completed** task group to a new JSON file. The command only reads group status and results. It never submits, cancels or retries tasks.

If you already have a group ID from `enrich run --no-wait` or a timeout, check its status. Use the original number of input rows for `--expected` so that an incomplete submission cannot pass by matching a smaller group count.

```bash
parallel-cli enrich status tgrp_example

parallel-cli enrich resume tgrp_example \
  --expected 250 \
  --checkpoint customers.sqlite \
  --output customers.json
```

If the download stops, repeat the same command. The first invocation starts from the beginning, even if you previously used `enrich poll`. Subsequent attempts use the last saved event cursor. If the download finished but file publication failed, choose a fresh output path and reuse the checkpoint.

## What gets saved

The output is a JSON array in stream order. Each record contains `run_id`, `input` and `output`. Identical inputs with different run IDs remain separate. This is a raw export. It does not reconstruct the original row order or validate a custom enrichment schema.

With `--json`, stdout contains a summary with `taskgroup_id`, `num_runs` and `output` (the file path). The records still go to the requested file.

- Use a private directory. The checkpoint and result contain unencrypted input and output data. Use a separate checkpoint per group and remove it after verifying your export.
- Choose a new output filename on a filesystem that supports hard links. Existing files are never replaced. Allow space for both the checkpoint and the export.
- A changed group ID, count or reported modification time invalidates reuse. If the service rejects a saved cursor, use a new checkpoint to restart the download.
- For active groups, failed tasks or uncertain submissions, inspect `enrich status` and `enrich poll` first. A group count alone cannot identify which rows were accepted. Avoid resubmitting the entire input blindly.
