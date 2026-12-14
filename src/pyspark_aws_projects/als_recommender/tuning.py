from collections.abc import Sequence
from dataclasses import dataclass
from operator import attrgetter

from pyspark_aws_projects.als_recommender.models import GridResult

DEFAULT_SEED = 42
DEFAULT_BLOCKS = 10  # Spark's ALS default for numUserBlocks / numItemBlocks
TRAIN_FRACTION = 0.8
TOP_K = 5  # recommendations per user
SHOW_USERS = 3  # users printed in the report
NO_RATINGS = "no ratings to train on"


@dataclass(frozen=True, slots=True)
class Tuning:
    ranks: tuple[int, ...]
    reg_params: tuple[float, ...]
    folds: int
    blocks: int = DEFAULT_BLOCKS


SMALL_GRID = Tuning(ranks=(10, 50), reg_params=(0.05, 0.1), folds=3)
COURSE_GRID = Tuning(ranks=(10, 50, 100, 150), reg_params=(0.01, 0.05, 0.1, 0.15), folds=5)


def best_result(results: Sequence[GridResult]) -> GridResult:
    """Lowest RMSE, the first one on a tie (as CrossValidator picks); empty -> ValueError."""
    return min(results, key=attrgetter("rmse"))


def require_ratings(count: int) -> None:
    """Raise ValueError(NO_RATINGS) when there is nothing to train on."""
    if count == 0:
        raise ValueError(NO_RATINGS)
