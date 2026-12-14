import pytest

from pyspark_aws_projects.als_recommender.tuning import (
    COURSE_GRID,
    DEFAULT_BLOCKS,
    NO_RATINGS,
    SMALL_GRID,
    Tuning,
    best_result,
    require_ratings,
)
from tests.shared.factories.als import GridResultFactory


@pytest.mark.parametrize("position", [0, 1, 2])
def test_best_result_picks_lowest_rmse_wherever_it_is(position: int) -> None:
    results = [GridResultFactory.build(rmse=1.0 + i) for i in range(3)]
    results[position] = GridResultFactory.build(rmse=0.5)

    assert best_result(results) is results[position]


def test_best_result_returns_first_on_tie() -> None:
    first = GridResultFactory.build(rank=10, rmse=0.9)
    second = GridResultFactory.build(rank=50, rmse=0.9)

    assert best_result([first, second]) is first


def test_best_result_raises_on_empty() -> None:
    with pytest.raises(ValueError, match="empty"):
        best_result([])


def test_require_ratings_raises_on_zero() -> None:
    with pytest.raises(ValueError, match=NO_RATINGS):
        require_ratings(0)


def test_require_ratings_passes_on_one() -> None:
    require_ratings(1)


def test_small_grid_values() -> None:
    assert Tuning(ranks=(10, 50), reg_params=(0.05, 0.1), folds=3) == SMALL_GRID
    assert SMALL_GRID.blocks == DEFAULT_BLOCKS


def test_course_grid_values() -> None:
    assert Tuning(ranks=(10, 50, 100, 150), reg_params=(0.01, 0.05, 0.1, 0.15), folds=5) == COURSE_GRID
    assert COURSE_GRID.blocks == DEFAULT_BLOCKS
