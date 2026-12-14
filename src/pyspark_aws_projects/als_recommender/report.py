from itertools import islice

from pyspark_aws_projects.als_recommender.models import GridResult, Recommendation, RecommenderReport
from pyspark_aws_projects.als_recommender.tuning import SHOW_USERS, TOP_K
from pyspark_aws_projects.common.table import format_table

UNKNOWN = "(unknown)"  # rendered for a None title


def _summary_lines(report: RecommenderReport) -> list[str]:
    return [
        f"Ratings: {report.ratings} ({report.users} users, {report.movies} movies)",
        f"Train/test split (seed {report.seed}): {report.train_ratings} train, {report.test_ratings} test",
    ]


def _describe(result: GridResult) -> str:
    return f"rank {result.rank}, regParam {result.reg_param:.2f}"


def _grid_lines(report: RecommenderReport) -> list[str]:
    rows = [[str(r.rank), f"{r.reg_param:.2f}", f"{r.rmse:.4f}"] for r in report.grid]
    table = format_table(["Rank", "RegParam", "RMSE"], rows, left_aligned=0)
    return [f"Cross-validation RMSE ({report.folds} folds)", *table, f"Best: {_describe(report.best)}"]


def _test_lines(report: RecommenderReport) -> list[str]:
    rmse = "-" if report.test_rmse is None else f"{report.test_rmse:.4f}"
    dropped = report.test_ratings - report.test_predictions
    return [f"Test RMSE: {rmse} on {report.test_predictions} ratings ({dropped} dropped: cold start)"]


def _first_users(recommendations: list[Recommendation]) -> list[Recommendation]:
    users = list(islice(dict.fromkeys(r.user_id for r in recommendations), SHOW_USERS))
    return [r for r in recommendations if r.user_id in users]


def _recommendation_lines(report: RecommenderReport) -> list[str]:
    users = len({r.user_id for r in report.recommendations})
    rows = [
        [str(r.user_id), str(r.movie_id), UNKNOWN if r.title is None else r.title, f"{r.predicted_rating:.2f}"]
        for r in _first_users(report.recommendations)
    ]
    table = format_table(["User", "Movie", "Title", "Predicted"], rows, left_aligned=3)
    return [
        f"Recommendations: {len(report.recommendations)} (top {TOP_K} for {users} users)",
        f"Top {TOP_K} for the first {SHOW_USERS} users",
        *table,
    ]


def format_report(report: RecommenderReport) -> str:
    """Render the report as text; layout in the spec."""
    sections = [_summary_lines(report), _grid_lines(report), _test_lines(report), _recommendation_lines(report)]
    return "\n\n".join("\n".join(lines) for lines in sections) + "\n"
