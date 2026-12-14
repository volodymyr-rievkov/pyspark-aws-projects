from collections.abc import Sequence

EMPTY = "(none)"
GAP = "  "


def format_table(headers: Sequence[str], rows: Sequence[Sequence[str]], left_aligned: int = 1) -> list[str]:
    """Lay out rows under headers; the first `left_aligned` columns align left, the rest right."""
    if not rows:
        return [EMPTY]
    widths = [max(len(cell) for cell in column) for column in zip(headers, *rows, strict=True)]
    return [
        GAP.join(
            cell.ljust(widths[i]) if i < left_aligned else cell.rjust(widths[i]) for i, cell in enumerate(line)
        ).rstrip()
        for line in [headers, *rows]
    ]
