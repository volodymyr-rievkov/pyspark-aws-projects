from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class GridResult:
    rank: int
    reg_param: float
    rmse: float  # average over the CV folds


@dataclass(frozen=True, slots=True)
class Recommendation:
    user_id: int
    movie_id: int
    title: str | None  # None when the movie isn't in movies.csv
    predicted_rating: float


@dataclass(frozen=True, slots=True)
class RecommenderReport:
    ratings: int
    users: int  # distinct userId in the ratings
    movies: int  # distinct movieId in the ratings (rated movies, not movies.csv rows)
    seed: int
    train_ratings: int
    test_ratings: int
    folds: int
    grid: list[GridResult]  # grid order (rank-major, then regParam)
    best: GridResult
    test_predictions: int  # test rows left after the cold-start drop
    test_rmse: float | None  # None when no test rows are left
    recommendations: list[Recommendation]  # ordered by user, rating desc, movie
