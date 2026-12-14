from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from pyspark_aws_projects.als_recommender.models import GridResult, Recommendation
from pyspark_aws_projects.als_recommender.schema import MOVIE_ID, RATING, TITLE, USER_ID

if TYPE_CHECKING:
    from pyspark.ml.param import Param
    from pyspark.sql import Row

RANK = "rank"  # ALS Param names, as they appear in CrossValidator's param maps
REG_PARAM = "regParam"


def to_grid_results(param_maps: Sequence[Mapping["Param[Any]", Any]], metrics: Sequence[float]) -> list[GridResult]:
    """Pair each CrossValidator param map with its average metric, in order."""
    results = []
    for param_map, metric in zip(param_maps, metrics, strict=True):
        values = {param.name: value for param, value in param_map.items()}
        results.append(GridResult(rank=int(values[RANK]), reg_param=float(values[REG_PARAM]), rmse=float(metric)))
    return results


def to_recommendations(rows: Sequence["Row"]) -> list[Recommendation]:
    """Convert titled recommendation rows to models, keeping order."""
    return [Recommendation(row[USER_ID], row[MOVIE_ID], row[TITLE], float(row[RATING])) for row in rows]
