#!/usr/bin/env bash
# Presentation demo: runs the crucial commands from README.md. Run from anywhere: bash <this file>
source "$(dirname "$0")/../../../scripts/demo_lib.sh"

IN=output/streaming/in
CKPT=output/streaming/checkpoint
rm -rf "$IN" "$CKPT"
mkdir -p "$IN"
cp data/streaming/WordData.txt "$IN/"

title "streaming: Structured Streaming word count, one batch over the folder"
run uv run python -m pyspark_aws_projects.streaming "$IN"

title "With a checkpoint: first run counts the existing file"
run uv run python -m pyspark_aws_projects.streaming "$IN" --checkpoint "$CKPT"

title "Drop a new file into the folder: only its lines are read, totals keep growing"
printf 'Apple\nApple\nPen\n' > "$IN/new_file.txt"
run cat "$IN/new_file.txt"
run uv run python -m pyspark_aws_projects.streaming "$IN" --checkpoint "$CKPT"

title "Run again with no new files"
run uv run python -m pyspark_aws_projects.streaming "$IN" --checkpoint "$CKPT"
