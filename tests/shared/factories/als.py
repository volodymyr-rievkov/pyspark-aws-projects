import csv
import io
from dataclasses import astuple, dataclass, replace
from typing import Any

from pyspark.sql import Row

from pyspark_aws_projects.als_recommender.models import GridResult, Recommendation


@dataclass(frozen=True, slots=True)
class Rating:
    user_id: int | None
    movie_id: int | None
    rating: float | None
    timestamp: int | None


@dataclass(frozen=True, slots=True)
class Movie:
    movie_id: int
    title: str
    genres: str


_RATING = Rating(user_id=1, movie_id=1, rating=4.0, timestamp=964982703)
_MOVIE = Movie(movie_id=1, title="Toy Story (1995)", genres="Adventure|Animation|Children|Comedy|Fantasy")
_GRID_RESULT = GridResult(rank=10, reg_param=0.1, rmse=0.9213)
_RECOMMENDATION = Recommendation(user_id=1, movie_id=1, title="Toy Story (1995)", predicted_rating=4.5)


class RatingFactory:
    @staticmethod
    def build(**overrides: Any) -> Rating:
        return replace(_RATING, **overrides)

    @staticmethod
    def build_line(**overrides: Any) -> str:
        """CSV line in schema column order; a None field becomes an empty field."""
        rating = RatingFactory.build(**overrides)
        return ",".join("" if value is None else str(value) for value in astuple(rating))


class MovieFactory:
    @staticmethod
    def build(**overrides: Any) -> Movie:
        return replace(_MOVIE, **overrides)

    @staticmethod
    def build_line(**overrides: Any) -> str:
        """CSV line in schema column order; quotes and commas are escaped."""
        buffer = io.StringIO()
        csv.writer(buffer, lineterminator="").writerow(astuple(MovieFactory.build(**overrides)))
        return buffer.getvalue()


class GridResultFactory:
    @staticmethod
    def build(**overrides: Any) -> GridResult:
        return replace(_GRID_RESULT, **overrides)


class RecommendationFactory:
    @staticmethod
    def build(**overrides: Any) -> Recommendation:
        return replace(_RECOMMENDATION, **overrides)

    @staticmethod
    def build_row(**overrides: Any) -> Row:
        rec = RecommendationFactory.build(**overrides)
        return Row(userId=rec.user_id, movieId=rec.movie_id, title=rec.title, rating=rec.predicted_rating)
