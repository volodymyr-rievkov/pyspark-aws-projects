import numpy as np
import pytest
from pyspark.ml.param import Param, Params

from pyspark_aws_projects.als_recommender.rows import RANK, REG_PARAM, to_grid_results, to_recommendations
from tests.shared.factories.als import GridResultFactory, RecommendationFactory


def _param(name: str) -> Param[object]:
    return Param(Params._dummy(), name, "")


def test_to_grid_results_keeps_order_and_converts_values() -> None:
    maps = [{_param(RANK): 10, _param(REG_PARAM): 0.05}, {_param(RANK): 50, _param(REG_PARAM): 0.1}]

    results = to_grid_results(maps, [np.float64(0.9816), np.float64(0.9148)])

    assert results == [
        GridResultFactory.build(rank=10, reg_param=0.05, rmse=0.9816),
        GridResultFactory.build(rank=50, reg_param=0.1, rmse=0.9148),
    ]
    assert all(type(r.rmse) is float for r in results)
    assert all(type(r.rank) is int and type(r.reg_param) is float for r in results)


def test_to_grid_results_works_with_params_in_either_key_order() -> None:
    maps = [{_param(REG_PARAM): 0.1, _param(RANK): 10}]

    assert to_grid_results(maps, [0.5]) == [GridResultFactory.build(rank=10, reg_param=0.1, rmse=0.5)]


def test_to_grid_results_raises_on_different_lengths() -> None:
    with pytest.raises(ValueError, match="argument"):
        to_grid_results([{_param(RANK): 10, _param(REG_PARAM): 0.1}], [0.5, 0.6])


def test_to_grid_results_empty() -> None:
    assert to_grid_results([], []) == []


def test_to_recommendations_keeps_order_none_title_and_floats() -> None:
    rows = [
        RecommendationFactory.build_row(user_id=2, movie_id=7, title=None, predicted_rating=3),
        RecommendationFactory.build_row(user_id=1, movie_id=4, title="Movie 4", predicted_rating=4.5),
    ]

    result = to_recommendations(rows)

    assert result == [
        RecommendationFactory.build(user_id=2, movie_id=7, title=None, predicted_rating=3.0),
        RecommendationFactory.build(user_id=1, movie_id=4, title="Movie 4", predicted_rating=4.5),
    ]
    assert type(result[0].predicted_rating) is float


def test_to_recommendations_empty() -> None:
    assert to_recommendations([]) == []
