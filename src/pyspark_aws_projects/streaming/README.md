# 4. streaming: streaming count
- **Tasks:** Structured Streaming word count over files dropped into a folder (`readStream.text`, `groupBy.count`,
  `complete` output). The course's DStream version counts whole lines; DStreams are legacy, so skip them.
- **Deps group:** `spark`. **Status:** implemented. Spec: `specs/streaming/SPEC.md`.

## Run
```
uv run python -m pyspark_aws_projects.streaming data/streaming
uv run python -m pyspark_aws_projects.streaming data/streaming --watch --timeout 60
uv run python -m pyspark_aws_projects.streaming data/streaming --checkpoint output/checkpoint
```
- **once** (default): count every file in the folder now, print a sorted table, exit.
- **`--watch`**: print the whole count table to the console after every batch, until `--timeout SECONDS` (or until
  the process is killed). Drop files into the folder to see the counts grow.
- **`--checkpoint DIR`**: keep the counts and the files already read between runs. A second run with no new files
  prints `No new lines: nothing to count.`; after adding a file, only its lines are read and the totals are running
  totals. Don't reuse one checkpoint for another folder.

## Presentation demo
```
bash src/pyspark_aws_projects/streaming/demo.sh
```
- Copies `data/streaming/WordData.txt` into `output/streaming/in`, counts it once, then with a checkpoint:
  first run, a new file dropped in (only its 3 lines are read, totals grow), and a run with no new files.
