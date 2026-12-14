# als-recommender: Movie recommender with MLlib ALS (course project 3)

## 1. Goal and scope

Port the course's "Collaborative filtering" notebook to a tested command-line project. It reads MovieLens-small
ratings and movies, splits the ratings 80/20, tunes an explicit-feedback **ALS** model with a
`ParamGridBuilder` + `CrossValidator` grid (RMSE), evaluates the best model on the test split, and builds the top-5
recommendations per user with `recommendForAllUsers` + `explode`. It prints a text report and, when asked, saves
every recommendation (with the movie title) as CSV.

**Kept from the course (on purpose):** `nonnegative=True`, `implicitPrefs=False`, `coldStartStrategy="drop"`, RMSE,
top 5. Predictions are **not capped** at 5.0 (real top predictions reach 5.54), and recommendations **may include
movies the user already rated**. Both are known limitations of the course code, kept so the results match it.

**Changed from the course:**
- **Seeds:** the split, ALS and `CrossValidator` are seeded (`--seed`, default 42).
- **Grid:** the default grid is small. `--course-grid` runs the course's 16 × 5-fold grid (§3).
- **Schemas:** the readers use explicit schemas, not `inferSchema`.
- **Titles:** the course joins movies onto the ratings before training, which ALS ignores. Here the titles are joined
  onto the recommendations instead.

**Non-goals:** implicit feedback, saving or loading the model, capping predictions, filtering already-rated movies,
genres, timestamp-based splits, Databricks, AWS, a data download script, a CLI helper shared with the other projects.

## 2. Input data

Both files are copied by hand from the course clone
(`Code/04-Collaborative filtering/Data Set/Colaborative Filtering Dataset/`) into `data/` (gitignored, never
committed). Both use LF line endings and UTF-8.

- `ratings.csv`: header `userId,movieId,rating,timestamp`, 100,836 rows. 610 users, each with at least 20 ratings;
  9,724 distinct movies. Ratings run 0.5–5.0 in 0.5 steps (mean 3.5016). No duplicate (user, movie) pairs, no empty
  fields, no quotes.
- `movies.csv`: header `movieId,title,genres`, 9,742 rows, unique `movieId`. Every rated movie is listed.
  2,080 titles are quoted (commas inside), and one has an escaped quote: `7789,"11'09""01 - September 11 (2002)",Drama`.
  34 movies have genres `(no genres listed)`.

(All facts checked 2026-12-14 with plain Python.)

**Quote escaping:** Spark's CSV default escape character is `\`. With it, the title `11'09""01 …` loads with its
surrounding quotes still in it. The movies reader therefore sets `escape='"'` (verified: it then loads as
`11'09"01 - September 11 (2002)`). The ratings reader doesn't need it.

## 3. Tasks and tuning

| # | Task | Course code | Here |
|---|---|---|---|
| 1 | Load ratings and movies | `inferSchema` reads | explicit schemas, `FAILFAST`; movies with `escape='"'` |
| 2 | Split 80/20 | `randomSplit([0.8, 0.2])` | `randomSplit([TRAIN_FRACTION, 1 - TRAIN_FRACTION], seed)` |
| 3 | ALS estimator | `ALS(..., nonnegative=True, implicitPrefs=False, coldStartStrategy="drop")` | the same + `seed`, `numUserBlocks`/`numItemBlocks` = `tuning.blocks` |
| 4 | Grid + 5-fold CV on RMSE | rank [10, 50, 100, 150] × regParam [.01, .05, .1, .15], 5 folds | `SMALL_GRID` by default, `COURSE_GRID` with `--course-grid`; `CrossValidator(seed=seed)` |
| 5 | Test RMSE of the best model | `evaluator.evaluate(best_model.transform(test))` | the same, plus the number of test rows dropped by cold start |
| 6 | Top-5 per user, exploded | `recommendForAllUsers(5)` + `explode` | the same, joined to titles, sorted, printed for the first 3 users and saved with `--output` |

Grids (`tuning.py`, §5.4):

| Name | rank | regParam | folds | ALS fits | Time on the owner's machine (`local[*]`, 12 cores) |
|---|---|---|---|---|---|
| `SMALL_GRID` (default) | 10, 50 | 0.05, 0.1 | 3 | 4 × 3 + 1 refit = 13 | about 1.5–2 min (measured) |
| `COURSE_GRID` | 10, 50, 100, 150 | 0.01, 0.05, 0.1, 0.15 | 5 | 16 × 5 + 1 = 81 | 30+ min (estimate, not run) |

`CrossValidator` refits the best grid point on the whole training split (the "+ 1"). Its `bestModel` is the point
with the **lowest** average RMSE, the **first one** on a tie (`np.argmin`), which is the same point
`tuning.best_result` picks from the average metrics (§5.4).

**ALS blocks:** `--blocks` (default 10, Spark's default) sets both `numUserBlocks` and `numItemBlocks`. On tiny test
data, 10 blocks cost about 10 s per fit at `local[1]`, against 2 s with 1 block (measured). The tests use 1 block.
The block count changes the factors, so the reference answers (§9) hold for **10 blocks only**.

## 4. Architecture

The same shape as `employee_df`: pure functions hold the rules, the converters and the formatting. Thin wrappers
only chain DataFrame/MLlib calls. Unit tests run the wrappers against `MagicMock`s with the MLlib classes and `sf`
patched, because `ALS()` (and every other MLlib estimator) asserts a running `SparkContext` in its constructor
(verified: `AssertionError`). `pyspark.ml.param.Param` and `ParamGridBuilder` work without Spark (verified), so the
converter tests use real `Param` objects. Real Spark tests prove the semantics in `tests/integration/`.

```
src/pyspark_aws_projects/als_recommender/
├── __init__.py            (exists, keep empty)
├── __main__.py            CLI: python -m pyspark_aws_projects.als_recommender <ratings> <movies> [options]
├── schema.py              column names, RATINGS_SCHEMA, MOVIES_SCHEMA
├── models.py              GridResult, Recommendation, RecommenderReport
├── tuning.py              Tuning, SMALL_GRID, COURSE_GRID, constants, best_result(), require_ratings() (no pyspark)
├── rows.py                Param maps / Rows -> models (no Spark session needed)
├── pipeline.py            DataFrame/MLlib wrappers and run_pipeline()
└── report.py              format_report()
```

Dependency direction: `__main__` → `pipeline`, `report`, `tuning`, `common.spark_session`. `pipeline` → `schema`,
`tuning`, `rows`, `models`. `rows` → `schema`, `models`. `tuning` → `models`. `report` → `models`, `tuning`,
`common.table`. Nothing imports `__main__`.

### 4.1 Hard rules for all Spark code

1. The rules of `specs/employee-df/SPEC.md` §4.1 still hold: no `first()`, `take()`, `head()`, `top()`,
   `takeOrdered()`, `isEmpty()`, `show()` or `toPandas()` in `src/` or tests (use `count()` and `collect()`).
   `from pyspark.sql import functions as sf`. Columns are named through the `schema.py` constants. No `print()`.
   `DataFrame`/`SparkSession` and the MLlib model types are imported under `if TYPE_CHECKING:` and used as string
   annotations. The exception is MLlib classes that `pipeline.py` instantiates (`ALS`, `RegressionEvaluator`,
   `ParamGridBuilder`, `CrossValidator`): they are imported at runtime so the unit tests can patch them with
   `mocker.patch.object(pipeline, "ALS")` and so on.
2. **Never read private MLlib members** (`_java_obj`, `Params._dummy()` in `src/`). The best grid point comes from
   `getEstimatorParamMaps()` + `avgMetrics` (§5.5). Tests may use `Params._dummy()` to build a `Param`.
3. `avgMetrics` items are `numpy.float64`, and recommendation ratings are float32 values that Spark returns as
   Python `float`. Convert every metric with `float(...)` in `rows.py`, so the models only hold plain Python floats.
4. Sorting is always fully determined: recommendations order by `userId` asc, predicted rating desc, `movieId` asc.
   Real data has exact ties (user 3: movies 5746 and 6835 both score 4.896204948425293), so the `movieId` tiebreak is
   needed.

## 5. Modules, signatures and behavior

Signatures are exact. Code is fully typed (mypy strict also checks the tests). Docstrings are at most 3 lines.

### 5.1 Dependency: numpy in a new `ml` group

`pyspark.ml` imports numpy at import time, and numpy isn't installed (verified: `ModuleNotFoundError`).

- `uv add --group ml numpy` (resolves the latest numpy that supports Python 3.13; record the version in the commit
  body).
- `pyproject.toml`: `[tool.uv] default-groups = ["dev", "spark", "ml"]`, so local `uv sync` and `uv run` install it.
- `.github/projects.json`: `"als_recommender": { "groups": ["spark", "ml"], "depends_on": ["common"] }`. CI installs
  `--group spark --group ml` for this project only. Java is still set up, because `spark` is in the list
  (`scripts/select_projects.py` `_matrix_entry`).

### 5.2 `schema.py`

```python
USER_ID = "userId"
MOVIE_ID = "movieId"
RATING = "rating"            # the input rating, and ALS's name for the predicted score in recommendations
TIMESTAMP = "timestamp"
TITLE = "title"
GENRES = "genres"
PREDICTION = "prediction"    # ALS transform() output column
RECOMMENDATIONS = "recommendations"   # recommendForAllUsers() array column
RATINGS_COLUMNS = (USER_ID, MOVIE_ID, RATING, TIMESTAMP)
MOVIES_COLUMNS = (MOVIE_ID, TITLE, GENRES)
RECOMMENDATION_COLUMNS = (USER_ID, MOVIE_ID, TITLE, RATING)   # saved CSV column order
RATINGS_HEADER = ",".join(RATINGS_COLUMNS)
MOVIES_HEADER = ",".join(MOVIES_COLUMNS)

RATINGS_SCHEMA = StructType(
    [
        StructField(USER_ID, IntegerType()),
        StructField(MOVIE_ID, IntegerType()),
        StructField(RATING, DoubleType()),
        StructField(TIMESTAMP, LongType()),
    ]
)
MOVIES_SCHEMA = StructType(
    [
        StructField(MOVIE_ID, IntegerType()),
        StructField(TITLE, StringType()),
        StructField(GENRES, StringType()),
    ]
)
```

ALS needs integer user and item ids, so `IntegerType` is required (the real maximum `movieId` is 193,609).
`recommendForAllUsers` returns `struct<userId:int,recommendations:array<struct<movieId:int,rating:float>>>`
(verified).

### 5.3 `models.py`

```python
@dataclass(frozen=True, slots=True)
class GridResult:
    rank: int
    reg_param: float
    rmse: float              # average over the CV folds


@dataclass(frozen=True, slots=True)
class Recommendation:
    user_id: int
    movie_id: int
    title: str | None        # None when the movie isn't in movies.csv
    predicted_rating: float


@dataclass(frozen=True, slots=True)
class RecommenderReport:
    ratings: int
    users: int               # distinct userId in the ratings
    movies: int              # distinct movieId in the ratings (rated movies, not movies.csv rows)
    seed: int
    train_ratings: int
    test_ratings: int
    folds: int
    grid: list[GridResult]   # grid order (rank-major, then regParam)
    best: GridResult
    test_predictions: int    # test rows left after the cold-start drop
    test_rmse: float | None  # None when no test rows are left
    recommendations: list[Recommendation]   # §4.1 rule 4 order
```

### 5.4 `tuning.py` (pure, no pyspark import)

```python
DEFAULT_SEED = 42
DEFAULT_BLOCKS = 10          # Spark's ALS default for numUserBlocks / numItemBlocks
TRAIN_FRACTION = 0.8
TOP_K = 5                    # recommendations per user
SHOW_USERS = 3               # users printed in the report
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
    # min(results, key=attrgetter("rmse")); min() raises ValueError on an empty sequence


def require_ratings(count: int) -> None:
    """Raise ValueError(NO_RATINGS) when there is nothing to train on."""
    # count == 0 -> raise ValueError(NO_RATINGS)
```

Why `require_ratings`: ALS on an empty DataFrame fails deep in the JVM with
`IllegalArgumentException: requirement failed: No ratings available from MapPartitionsRDD…` (verified). A plain
message is clearer, and the guard runs before any fit.

### 5.5 `rows.py` (pure; may import `Param`/`Row` for typing, needs no session)

```python
RANK = "rank"                # ALS Param names, as they appear in CrossValidator's param maps
REG_PARAM = "regParam"

def to_grid_results(param_maps: Sequence[Mapping[Param, Any]], metrics: Sequence[float]) -> list[GridResult]
    # zip(param_maps, metrics, strict=True); per map: values by param.name ->
    #   GridResult(rank=int(values[RANK]), reg_param=float(values[REG_PARAM]), rmse=float(metric))
    # keeps order; lengths differ -> ValueError (from zip strict)
def to_recommendations(rows: Sequence[Row]) -> list[Recommendation]
    # Recommendation(row[USER_ID], row[MOVIE_ID], row[TITLE], float(row[RATING])); keeps order
```

A missing title stays `None` here; only the report renders it (§5.7). `to_grid_results` reads the params by
**name** (verified: `{p.name: v for p, v in cv_model.getEstimatorParamMaps()[0].items()}` gives
`{"rank": 10, "regParam": 0.1}`), so it needs neither the estimator nor a session.

### 5.6 `pipeline.py` (thin DataFrame/MLlib wrappers)

```python
def load_ratings(spark: "SparkSession", path: str) -> "DataFrame"
    # spark.read.schema(RATINGS_SCHEMA).option("header", True).option("mode", "FAILFAST").csv(path)
def load_movies(spark: "SparkSession", path: str) -> "DataFrame"
    # spark.read.schema(MOVIES_SCHEMA).option("header", True).option("mode", "FAILFAST")
    #   .option("escape", '"').csv(path)
def count_distinct(frame: "DataFrame", column: str) -> int
    # frame.select(column).distinct().count()
def split_ratings(ratings: "DataFrame", seed: int) -> tuple["DataFrame", "DataFrame"]
    # train, test = ratings.randomSplit([TRAIN_FRACTION, 1 - TRAIN_FRACTION], seed=seed); return train, test
def build_als(seed: int, blocks: int) -> ALS
    # ALS(userCol=USER_ID, itemCol=MOVIE_ID, ratingCol=RATING, nonnegative=True, implicitPrefs=False,
    #     coldStartStrategy="drop", seed=seed, numUserBlocks=blocks, numItemBlocks=blocks)
def build_evaluator() -> RegressionEvaluator
    # RegressionEvaluator(metricName="rmse", labelCol=RATING, predictionCol=PREDICTION)
def tune(train: "DataFrame", tuning: Tuning, seed: int) -> "CrossValidatorModel"
    # als = build_als(seed, tuning.blocks)
    # grid = ParamGridBuilder().addGrid(als.rank, list(tuning.ranks)).addGrid(als.regParam, list(tuning.reg_params)).build()
    # CrossValidator(estimator=als, estimatorParamMaps=grid, evaluator=build_evaluator(),
    #                numFolds=tuning.folds, seed=seed).fit(train)
def grid_results(cv_model: "CrossValidatorModel") -> list[GridResult]
    # to_grid_results(cv_model.getEstimatorParamMaps(), cv_model.avgMetrics)
def score(model: "ALSModel", test: "DataFrame") -> tuple[int, float | None]
    # predictions = model.transform(test).cache(); count = predictions.count()
    # return count, (None if count == 0 else float(build_evaluator().evaluate(predictions)))
def top_recommendations(model: "ALSModel", k: int) -> "DataFrame"
    # model.recommendForAllUsers(k)
    #   .select(USER_ID, sf.explode(RECOMMENDATIONS).alias("item"))
    #   .select(USER_ID, sf.col(f"item.{MOVIE_ID}").alias(MOVIE_ID), sf.col(f"item.{RATING}").alias(RATING))
def with_titles(recommendations: "DataFrame", movies: "DataFrame") -> "DataFrame"
    # recommendations.join(movies.select(MOVIE_ID, TITLE), MOVIE_ID, "left")
    #   .select(*RECOMMENDATION_COLUMNS)
    #   .orderBy(sf.col(USER_ID).asc(), sf.col(RATING).desc(), sf.col(MOVIE_ID).asc())
def save_recommendations(recommendations: "DataFrame", path: str) -> None
    # recommendations.coalesce(1).write.mode("overwrite").option("header", True).option("escape", '"').csv(path)
def run_pipeline(
    ratings: "DataFrame", movies: "DataFrame", tuning: Tuning, seed: int
) -> tuple[RecommenderReport, "DataFrame"]
    """Train, evaluate and recommend; also returns the titled recommendations frame for saving."""
```

`run_pipeline`, in this order:

1. `ratings = ratings.cache()`. `total = ratings.count()`, then `require_ratings(total)`.
2. `train, test = split_ratings(ratings, seed)`.
3. `cv_model = tune(train, tuning, seed)`, `grid = grid_results(cv_model)`, `model = cv_model.bestModel`.
4. `test_predictions, test_rmse = score(model, test)`.
5. `frame = with_titles(top_recommendations(model, TOP_K), movies).cache()`.
6. It returns `RecommenderReport(...)` with `users`/`movies` from `count_distinct`, `train_ratings`/`test_ratings`
   from `.count()`, `folds=tuning.folds`, `best=best_result(grid)`, and
   `recommendations=to_recommendations(frame.collect())`, together with `frame`.

If it grows past ~40 lines, move steps 4–6 into a private `_report(...)` helper. `pipeline.py` defines the alias
`item` used in `top_recommendations` as a module constant `_ITEM = "item"`.

**Notes (verified on Spark 4.3, 2026-12-14):**
- With `recommendForAllUsers(k)` and fewer than `k` movies, each user gets every movie (4 items, k=5 → 4 each).
- `orderBy(...)` then `coalesce(1)` keeps the sort order in the written file (checked on 8 input partitions).
- Writing with `escape='"'` gives standard CSV (`"Movie ""Six"", Part 2"`), which Python's `csv` module reads back.
  Without it Spark writes `\"`. A null title is written as an empty field.
- `randomSplit` with a seed gives the same split at `local[1]` and `local[4]`, because the reader makes one
  partition for files this small.

### 5.7 `report.py`

```python
UNKNOWN = "(unknown)"        # rendered for a None title

def format_report(report: RecommenderReport) -> str
```

Exact output: sections separated by one blank line, every line ends in `\n`, no trailing whitespace. Tables come
from `common.table.format_table`. The grid table is fully right-aligned (`left_aligned=0`) and keeps grid order.
The recommendation table left-aligns User, Movie and Title (`left_aligned=3`). It shows the rows of the **first
`SHOW_USERS` distinct user ids in list order** (the list is already sorted by user). Formats: RMSE `.4f`, regParam
`.2f`, predicted rating `.2f`, test RMSE `.4f` or `-` when `None`. `top 5`/`first 3` come from `TOP_K`/`SHOW_USERS`.
Split the formatting into private helpers (for example `_summary_lines`, `_grid_lines`, `_test_lines`,
`_recommendation_lines`), each under the complexity limit.

Real data, default options (`SMALL_GRID`, seed 42, 10 blocks), rendered on 2026-12-14 from a prototype of exactly
this pipeline:

```
Ratings: 100836 (610 users, 9724 movies)
Train/test split (seed 42): 80578 train, 20258 test

Cross-validation RMSE (3 folds)
Rank  RegParam    RMSE
  10      0.05  0.9816
  10      0.10  0.9213
  50      0.05  0.9932
  50      0.10  0.9148
Best: rank 50, regParam 0.10

Test RMSE: 0.8706 on 19437 ratings (821 dropped: cold start)

Recommendations: 3050 (top 5 for 610 users)
Top 5 for the first 3 users
User  Movie   Title                                                 Predicted
1     177593  Three Billboards Outside Ebbing, Missouri (2017)           5.54
1     3494    True Grit (1969)                                           5.36
1     3030    Yojimbo (1961)                                             5.33
1     5915    Victory (a.k.a. Escape to Victory) (1981)                  5.27
1     171495  Cosmos                                                     5.23
2     131724  The Jinx: The Life and Deaths of Robert Durst (2015)       4.89
2     3925    Stranger Than Paradise (1984)                              4.56
2     89774   Warrior (2011)                                             4.56
2     80906   Inside Job (2010)                                          4.52
2     78836   Enter the Void (2009)                                      4.50
3     5746    Galaxy of Terror (Quest) (1981)                            4.90
3     6835    Alien Contamination (1980)                                 4.90
3     5181    Hangar 18 (1980)                                           4.82
3     4518    The Lair of the White Worm (1988)                          4.76
3     2851    Saturn 3 (1980)                                            4.69
```

The floats come from one machine. They are a check for the owner's local run (PLAN), not a test constant, except
where §9 says so.

### 5.8 `__main__.py`

```python
APP_NAME = "als-recommender"

def positive_int(value: str) -> int
    # int(value); < 1 -> raise argparse.ArgumentTypeError(f"must be a positive integer: {value}")
    # a non-integer raises ValueError, which argparse also turns into a usage error (exit 2)
def main(argv: Sequence[str] | None = None) -> int
    # argparse (prog=APP_NAME):
    #   positional "ratings" (help: path to ratings.csv), positional "movies" (help: path to movies.csv)
    #   --output DIR   (default None; help: directory to save all recommendations as CSV)
    #   --seed N       (type int, default DEFAULT_SEED)
    #   --blocks N     (type positive_int, default DEFAULT_BLOCKS; help: ALS user/item blocks, 1 is fastest on small data)
    #   --course-grid  (store_true; help: the course's full grid, much slower)
    # for path in (ratings, movies): if not Path(path).is_file(): stderr "error: input file not found: {path}\n";
    #   return 1   (no Spark started; the first missing file is reported)
    # tuning = replace(COURSE_GRID if course_grid else SMALL_GRID, blocks=blocks)
    # spark = create_spark_session(APP_NAME)
    # try:
    #     report, frame = run_pipeline(load_ratings(spark, ratings), load_movies(spark, movies), tuning, seed)
    #     sys.stdout.write(format_report(report))
    #     if output is not None:
    #         save_recommendations(frame, output)
    #         sys.stdout.write(f"Saved {len(report.recommendations)} recommendations to {output}\n")
    # finally: spark.stop()
    # return 0

if __name__ == "__main__":
    raise SystemExit(main())
```

Keep `main` under the complexity limit: move the file check into `_missing_file(paths: Sequence[str]) -> str | None`
and argument parsing into `_parse_args(argv) -> argparse.Namespace`.

Usage: `uv run python -m pyspark_aws_projects.als_recommender data/ratings.csv data/movies.csv [--output out/recs]
[--seed 42] [--blocks 10] [--course-grid]`.

## 6. Error contract and edge cases (Spark 4.3 behavior verified 2026-12-14)

| Input | Behavior |
|---|---|
| Header line | skipped by `header=True` (names come from the schema) |
| CRLF line endings, blank lines | read correctly; blank lines are skipped |
| Quoted title with commas / `""` | loads as the plain title (`escape='"'`); saved back as standard CSV |
| Header-only or empty ratings file | `require_ratings` raises `ValueError("no ratings to train on")` before any fit; the CLI exits with a traceback after `spark.stop()` |
| Bad number, too few or too many fields in ratings | `FAILFAST` raises `Py4JJavaError` with `MALFORMED_RECORD_IN_PARSING` **when the column is parsed**. `count()` does **not** parse (column pruning), so the error surfaces in the first job that reads every column (the CV fit). It propagates |
| Empty `rating` field | loads as null; the ALS fit raises `[USER_RAISED_EXCEPTION] Ratings MUST NOT be Null or NaN`. It propagates (the real data has none) |
| Rated movie missing from `movies.csv` | title `None`, printed `(unknown)`, saved as an empty field |
| Test rows for users/movies unseen in training | dropped by `coldStartStrategy="drop"`; counted as `test_ratings - test_predictions` |
| Every test row dropped, or an empty test split | `test_predictions=0`, `test_rmse=None` (printed `-`); the evaluator isn't called (it would raise `Nothing has been added to this summarizer`) |
| A CV validation fold left with no predictions | the evaluator raises inside `CrossValidator.fit`; it propagates. Can't happen on the real data (≥ 20 ratings per user) |
| Fewer than `TOP_K` movies | each user gets every movie |
| Predicted rating above 5.0 | kept (no capping) |
| `--output` dir exists | overwritten |
| `--output` on Windows without `HADOOP_HOME`/winutils | Spark raises `HADOOP_HOME and hadoop.home.dir are unset` (see `specs/employee-df/SPEC.md` §8.4) |
| Missing input file (CLI) | stderr `error: input file not found: <path>`, exit 1, Spark not started |
| Missing argument, `--blocks 0`, `--blocks x`, `--seed x` | argparse usage error, exit 2 |

## 7. Testing

### 7.1 Layout

```
tests/
├── shared/
│   ├── constants.py                                  + ALS_SAMPLE_REPORT (§7.4) and ALS_REFERENCE_* (§9)
│   └── factories/als.py                              Rating, Movie, RatingFactory, MovieFactory,
│                                                     GridResultFactory, RecommendationFactory
├── unit/pyspark_aws_projects/als_recommender/        (delete .gitkeep)
│   ├── conftest.py                                   `frame`, `functions`, `ml` fixtures
│   ├── tuning_test.py
│   ├── rows_test.py
│   ├── pipeline_test.py
│   ├── report_test.py
│   └── main_test.py
└── integration/
    ├── conftest.py                                   + `als_csvs`, `als_sample` fixtures
    ├── als_recommender_schema_spark_test.py          schemas ↔ Spark CSV reader
    ├── als_recommender_pipeline_spark_test.py        pipeline ↔ Spark MLlib on the factory sample
    ├── als_recommender_reference_data_test.py        pipeline ↔ Spark on data/ratings.csv + movies.csv (skips if absent)
    ├── als_recommender_writer_filesystem_test.py     save_recommendations ↔ local file system
    └── als_recommender_cli_subprocess_test.py        CLI ↔ Python subprocess
```

`schema.py` and `models.py` have no logic and no test file of their own; they're covered through the tests that use
them.

### 7.2 Test helpers (exact)

**`tests/shared/factories/als.py`.** `Rating` and `Movie` are input-row shapes that only the tests need, so they're
defined here, not in `src/`:

```python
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
    build(**overrides) -> Rating                     # replace(_RATING, **overrides)
    build_line(**overrides) -> str                   # CSV line in RATINGS_COLUMNS order; None -> empty field


class MovieFactory:
    build(**overrides) -> Movie
    build_line(**overrides) -> str                   # csv.writer(..., lineterminator="") so quotes/commas are escaped


class GridResultFactory:
    build(**overrides) -> GridResult


class RecommendationFactory:
    build(**overrides) -> Recommendation
    build_row(**overrides) -> Row                    # Row(userId=..., movieId=..., title=..., rating=...)
```

Every method is a `@staticmethod` with typed `**overrides: Any`, as in `tests/shared/factories/employee.py`.

**`tests/unit/pyspark_aws_projects/als_recommender/conftest.py`**

```python
@pytest.fixture
def frame(mocker: MockerFixture) -> MagicMock          # MagicMock(name="frame"), a stand-in DataFrame


@pytest.fixture
def functions(mocker: MockerFixture) -> MagicMock      # mocker.patch.object(pipeline, "sf")


@pytest.fixture
def ml(mocker: MockerFixture) -> SimpleNamespace
    # patches pipeline.ALS, pipeline.RegressionEvaluator, pipeline.ParamGridBuilder, pipeline.CrossValidator
    # and returns them as SimpleNamespace(als=..., evaluator=..., grid=..., cv=...)
```

Unit tests can't assert filter or column expressions on mocks (a comparison collapses to a bool). They assert the
call chain, the arguments that are plain values (column constants, `"left"`, `"overwrite"`, the seed), and the
converted result. Integration tests prove the semantics.

**`tests/integration/conftest.py`** (additions):

```python
@pytest.fixture
def als_csvs(tmp_path: Path) -> Callable[[Sequence[str], Sequence[str]], tuple[Path, Path]]:
    """Write RATINGS_HEADER + rating lines and MOVIES_HEADER + movie lines; return (ratings, movies) paths."""


@pytest.fixture
def als_sample(als_csvs) -> tuple[Path, Path]:
    """The §7.4 sample written as CSVs."""
```

`TEST_TUNING = Tuning(ranks=(2, 3), reg_params=(0.1,), folds=2, blocks=1)` goes in `tests/shared/constants.py`
(the pipeline, writer and reference tests use it).

### 7.3 What each test file must cover

- **tuning_test**: `best_result` picks the lowest RMSE wherever it is in the list; on a tie, it returns the first.
  An empty list raises `ValueError`. `require_ratings(0)` raises `ValueError` with `NO_RATINGS`, and 1 passes.
  `SMALL_GRID` and `COURSE_GRID` hold the §3 values with `blocks == DEFAULT_BLOCKS` (the course grid is a fact
  from the course, so it's asserted literally).
- **rows_test**: `to_grid_results` with real `Param(Params._dummy(), "rank", "")` / `"regParam"` keys gives
  `GridResult`s in order, converts `numpy.float64` metrics to `float` (`type(...) is float`), and works with the
  params in either key order. Different lengths raise `ValueError`. Empty → `[]`. `to_recommendations` keeps order,
  keeps a `None` title, and turns the rating into `float`. Empty → `[]`.
- **pipeline_test**:
  - `load_ratings`/`load_movies` pass the schema, `header`, `FAILFAST`, the path, and (movies only) `escape='"'`.
  - `count_distinct` selects the column, calls `distinct()` and returns the count.
  - `split_ratings` calls `randomSplit([0.8, 0.2], seed=<seed>)` and returns both parts in order.
  - `build_als` passes every §5.6 keyword argument. `build_evaluator` passes rmse, `RATING` and `PREDICTION`.
  - `tune` adds `als.rank` with the ranks list and `als.regParam` with the regParams list, builds
    `CrossValidator(estimator=..., estimatorParamMaps=..., evaluator=..., numFolds=tuning.folds, seed=seed)`, and
    returns `fit(train)`.
  - `grid_results` converts `getEstimatorParamMaps()` and `avgMetrics`.
  - `score` with a count of 0 → `(0, None)` and the evaluator isn't called. A count of 3 → `(3, <float>)`.
  - `top_recommendations` calls `recommendForAllUsers(k)` and `sf.explode(RECOMMENDATIONS)`.
  - `with_titles` joins `movies.select(MOVIE_ID, TITLE)` on `MOVIE_ID` with `"left"`, selects
    `RECOMMENDATION_COLUMNS` and orders the result.
  - `save_recommendations` ends in `.coalesce(1).write.mode("overwrite").option("header", True)
    .option("escape", '"').csv(path)`.
  - `run_pipeline` (patch the module's own wrappers with `mocker.patch.object(pipeline, ...)`): it caches, calls
    `require_ratings` **before** `tune`, fills every report field from the right wrapper, uses `cv_model.bestModel`
    for `score` and `top_recommendations`, asks for `TOP_K`, and returns the cached titled frame. Zero ratings →
    `ValueError` and `tune` is never called.
- **report_test**: `format_report(ALS_SAMPLE_REPORT)` equals the §7.4 string exactly. With `test_rmse=None`, the line
  is `Test RMSE: - on 0 ratings (8 dropped: cold start)`. With no recommendations, the table is `(none)` and the
  count line reads `Recommendations: 0 (top 5 for 0 users)`. A `None` title prints `(unknown)`. Only the first
  `SHOW_USERS` users print. No line has trailing whitespace, and the text ends with exactly one `\n`.
- **main_test** (patch `create_spark_session`, `load_ratings`, `load_movies`, `run_pipeline`,
  `save_recommendations` in the `__main__` module; the input files are `tmp_path` files): success prints the report,
  returns 0 and stops Spark. The default run passes `SMALL_GRID` (with `blocks=10`) and seed 42. `--course-grid`
  passes `COURSE_GRID`. `--blocks 1` and `--seed 7` reach `run_pipeline`. `--output` saves and prints the saved line
  after the report; without it, nothing is saved. When `run_pipeline` raises, `stop()` is still called and the
  error propagates. A missing ratings or movies file → exit 1, the message names that file, and no Spark starts.
  `--blocks 0`, `--blocks x` and no args → `SystemExit` with code 2. The default `argv` is `sys.argv`.
  `positive_int("3") == 3`.
- **als_recommender_schema_spark_test**: `RATINGS_HEADER` + `RatingFactory.build_line` rows (one with a `None`
  rating) read with `RATINGS_SCHEMA` give the factory values, with `None` for the empty field. `MOVIES_HEADER` +
  `MovieFactory.build_line` rows, including the title `Movie "Six", Part 2`, read through `load_movies` give the exact
  titles. A bad-number ratings row raises `MALFORMED_RECORD_IN_PARSING` on `collect()`.
- **als_recommender_pipeline_spark_test** (session `spark` fixture, `TEST_TUNING`; few jobs):
  - **Full run:** call `run_pipeline` on `als_sample` once (module-scoped, or one test with several asserts).
    Check the exact counts from §7.4: ratings 38, users 6, movies 7, train 30, test 8, test predictions 6. The grid
    is `[(2, 0.1), (3, 0.1)]` in order, with each RMSE finite and > 0. `best == best_result(grid)`. `test_rmse` is
    finite and > 0. There are 30 recommendations, 5 for each of the users 1–6, sorted by §4.1 rule 4. **Don't
    assert exact RMSEs or predictions:** they depend on the BLAS and the block count.
  - **Titles:** `with_titles` on a hand-made `spark.createDataFrame` of recommendations (one movie missing from
    movies) gives the `None` title and the §4.1 rule 4 order, including an exact rating tie broken by `movieId`.
  - **Cold start:** `score` on a test frame whose only user is unseen → `(0, None)`.
  - **Empty ratings:** a header-only ratings file → `run_pipeline` raises `ValueError(NO_RATINGS)`.
  - **Few movies:** `top_recommendations(model, 5)` on a 4-movie model gives 4 rows per user.
  - If any Spark behavior differs from §6, stop and report.
- **als_recommender_reference_data_test**: skips unless both `data/ratings.csv` and `data/movies.csv` exist. Runs
  `run_pipeline` with `REFERENCE_TUNING = Tuning(ranks=(10,), reg_params=(0.1,), folds=2)` (10 blocks, about 45 s at
  `local[1]`) and seed 42. Checks the §9 counts exactly and the test RMSE with `pytest.approx(abs=1e-4)`.
- **als_recommender_writer_filesystem_test** (uses `local_writes`): on a hand-made titled frame,
  `save_recommendations` writes exactly one `part-*.csv`. Its first line is `userId,movieId,title,rating`, Python's
  `csv.reader` gives the original titles back (quote, comma, empty for `None`), and the rows are in the frame's order.
  A second save to the same directory succeeds (overwrite).
- **als_recommender_cli_subprocess_test**: the sample CSVs with `--blocks 1` → exit 0, stdout contains
  `Ratings: 38 (6 users, 7 movies)` and `Recommendations: 30 (top 5 for 6 users)`, and stderr has no
  `[Stage`/`psutil`. (This takes about 35 s with the default grid; it runs once.) A missing path → exit 1 and the
  stderr message. `--output` (uses `local_writes`; combine it with the first run to save a second Spark start) →
  the `Saved 30 recommendations to …` line, and the directory has a `part-*.csv`.

### 7.4 Sample sets

**Integration sample** (`ALS_SAMPLE_RATINGS`, `ALS_SAMPLE_MOVIES` in `tests/shared/constants.py`, built with the
factories):

- Ratings: every user 1–6 rates every movie 1–6 with `rating=float((user * movie) % 5 + 1)` (36 rows). Users 1 and 2
  also rate movie 7: 4.5 and 2.5. All timestamps are `964982703`. That's 38 ratings, 6 users and 7 movies.
- Movies: 1–5 titled `Movie <n>`, 6 titled `Movie "Six", Part 2`, all with genres `Drama`. Movie 7 is **not**
  listed (a missing title).
- Verified with the prototype (seed 42, `TEST_TUNING`, `local[1]`, about 20 s): split 30 train / 8 test, 6 test
  predictions (2 dropped by cold start), 30 recommendations. The CV ran on 2 folds without an empty fold.

**Unit report sample** (`ALS_SAMPLE_REPORT`, hand-made with `GridResultFactory`/`RecommendationFactory`):

| Field | Value |
|---|---|
| ratings, users, movies | 38, 6, 7 |
| seed, train_ratings, test_ratings, folds | 42, 30, 8, 2 |
| grid | `GridResult(2, 0.1, 1.83064)`, `GridResult(3, 0.1, 2.01449)` |
| best | `GridResult(2, 0.1, 1.83064)` |
| test_predictions, test_rmse | 6, 2.76104 |
| recommendations | `(1, 4, "Movie 4", 4.587)`, `(1, 6, 'Movie "Six", Part 2', 2.426)`, `(2, 7, None, 3.0)`, `(10, 1, "Movie 1", 5.554)`, `(11, 2, "Movie 2", 0.5)` |

`format_report(ALS_SAMPLE_REPORT)` (rendered with `common.table.format_table`, 2026-12-14). User 11 is the fourth
user, so it isn't shown:

```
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
```

## 8. Tooling and repo changes

1. **New dependency:** numpy in the new `ml` group, which is added to `default-groups` (§5.1).
2. `.github/projects.json`: the `als_recommender` entry (§5.1), added in the first session that adds tests.
   `select_projects_test` requires a listed project to have both unit and integration test files, so that session
   also adds `als_recommender_schema_spark_test`. `projects.json`, `pyproject.toml` and `uv.lock` are shared files,
   so this PR's CI runs every project.
3. No settings class and no env vars read by the code, so no `.env.example` change.
4. Windows file writes need winutils + `HADOOP_HOME`; the owner's machine has them (`specs/employee-df/SPEC.md`
   §8.4). The writer and `--output` tests skip without it.
5. CI already installs Java for the `spark` group. No workflow change. `mypy` must accept the `pyspark.ml` types
   (pyspark ships `py.typed`). If it doesn't, stop and report rather than adding `type: ignore`s.
6. Spark logs `netlib-blas: JNI_OnLoad: dlopen(libopenblas.dll) failed` on Windows and falls back to the Java BLAS.
   It's harmless and expected; don't try to install a native BLAS.

## 9. Reference answers (real data, seed 42, 10 blocks; Spark 4.3, 2026-12-14)

| Value | Answer | Where it's checked |
|---|---|---|
| ratings / users / rated movies | 100836 / 610 / 9724 | reference test |
| movies.csv rows | 9742 | schema facts (§2) |
| split train / test | 80578 / 20258 (the same at `local[1]` and `local[4]`) | reference test |
| test predictions after cold start | 19437 (821 dropped) | reference test |
| test RMSE, `REFERENCE_TUNING` (rank 10, regParam 0.1, 2 folds) | 0.8735979861750386 (`approx(abs=1e-4)`) | reference test |
| recommendations | 3050 (5 × 610) | reference test |
| `SMALL_GRID` average RMSE | 0.9816, 0.9213, 0.9932, 0.9148 (rank-major) | manual CLI check (PLAN) |
| `SMALL_GRID` best / test RMSE | rank 50, regParam 0.1 / 0.8706 | manual CLI check |
| user 1 top movie | 177593, predicted 5.54 | manual CLI check |

The same `SMALL_GRID` run with `--blocks 1` gives a different model (best is still rank 50, regParam 0.1, but test
RMSE is 0.8712), which shows why the block count is part of the reference.

## 10. Docs to update

- `src/pyspark_aws_projects/als_recommender/README.md`: Status → implemented, the run command, a pointer to this spec.
- `data/README.md`: "For `als_recommender`: copy `ratings.csv` and `movies.csv` from
  `Code/04-Collaborative filtering/Data Set/Colaborative Filtering Dataset/` into `data/`."
- Root `README.md`: `als_recommender` implemented. It needs the `ml` group (installed by default). The default run
  takes about 2 minutes and `--course-grid` 30+. The reference test skips without the two data files.
