from pyspark_aws_projects.cdc.models import RunSummary


def format_run(summary: RunSummary) -> str:
    """The three-line run report of `cdc job`."""
    changes, previous = summary.changes, summary.previous_rows
    if changes is None:
        kind, rows = "full load", f"{summary.rows}"
    else:
        kind = f"changes: I={changes.inserts} U={changes.updates} D={changes.deletes}"
        rows = f"{previous} -> {summary.rows}"
    return f"Input: {summary.source} ({kind})\nRows: {rows}\nSnapshot: {summary.snapshot}\n"


def format_upload(count: int, noun: str, uri: str) -> str:
    return f"Uploaded {count} {noun} to {uri}\n"
