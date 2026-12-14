from dataclasses import replace

from pyspark_aws_projects.als_recommender.models import RecommenderReport
from pyspark_aws_projects.als_recommender.report import UNKNOWN, format_report
from pyspark_aws_projects.als_recommender.tuning import SHOW_USERS
from tests.shared.constants import ALS_SAMPLE_REPORT
from tests.shared.factories.als import RecommendationFactory

SAMPLE_TEXT = """\
Ratings: 38 (6 users, 7 movies)
Train/test split (seed 42): 30 train, 8 test

Cross-validation RMSE (2 folds)
Rank  RegParam    RMSE
   2      0.10  1.8306
   3      0.10  2.0145
Best: rank 2, regParam 0.10

Test RMSE: 2.7610 on 6 ratings (2 dropped: cold start)

Recommendations: 5 (top 5 for 4 users)
Top 5 for the first 3 users
User  Movie  Title                Predicted
1     4      Movie 4                   4.59
1     6      Movie "Six", Part 2       2.43
2     7      (unknown)                 3.00
10    1      Movie 1                   5.55
"""


def _report(**overrides: object) -> RecommenderReport:
    return replace(ALS_SAMPLE_REPORT, **overrides)  # type: ignore[arg-type]


def test_format_report_matches_the_sample_text_exactly() -> None:
    assert format_report(ALS_SAMPLE_REPORT) == SAMPLE_TEXT


def test_a_missing_test_rmse_prints_a_dash() -> None:
    text = format_report(_report(test_predictions=0, test_rmse=None, test_ratings=8))

    assert "Test RMSE: - on 0 ratings (8 dropped: cold start)\n" in text


def test_no_recommendations_print_none_and_zero_users() -> None:
    text = format_report(_report(recommendations=[]))

    assert "Recommendations: 0 (top 5 for 0 users)\n" in text
    assert text.endswith("Top 5 for the first 3 users\n(none)\n")


def test_a_missing_title_prints_unknown() -> None:
    report = _report(recommendations=[RecommendationFactory.build(title=None)])

    assert UNKNOWN in format_report(report)


def test_only_the_first_show_users_users_are_printed() -> None:
    recommendations = [RecommendationFactory.build(user_id=user, movie_id=user) for user in range(1, 6)]

    lines = format_report(_report(recommendations=recommendations)).splitlines()

    assert [line.split()[0] for line in lines[-SHOW_USERS:]] == ["1", "2", "3"]
    assert "4" not in [line.split()[0] for line in lines[-SHOW_USERS - 1 :]][1:]


def test_no_line_has_trailing_whitespace_and_the_text_ends_with_one_newline() -> None:
    text = format_report(ALS_SAMPLE_REPORT)

    assert all(line == line.rstrip() for line in text.splitlines())
    assert text.endswith("\n")
    assert not text.endswith("\n\n")
