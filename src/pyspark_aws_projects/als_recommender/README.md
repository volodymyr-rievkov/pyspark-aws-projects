# 3. als_recommender: movie recommender (MLlib ALS)
- **Data:** MovieLens-small `movies.csv` (9,742) and `ratings.csv` (100,836).
- **Tasks:** 80/20 split, ALS (explicit, `coldStartStrategy="drop"`), grid over rank/regParam with
  CrossValidator, RMSE on test, top-5 `recommendForAllUsers` exploded to rows and joined to titles.
- **Deps groups:** `spark`, `ml` (numpy). **Status:** implemented.
- **Run:** `uv run python -m pyspark_aws_projects.als_recommender data/ratings.csv data/movies.csv [--output out/recs]
  [--seed 42] [--blocks 10] [--course-grid]` prints the text report and, with `--output`, saves every recommendation
  as CSV. The default run takes about 2 minutes; `--course-grid` 30+. Needs Java 17+ (and winutils + `HADOOP_HOME` on
  Windows for `--output`). Spec: `specs/als-recommender/SPEC.md`.

## Presentation demo
```
bash src/pyspark_aws_projects/als_recommender/demo.sh
```
- Trains with the default grid (about 2 minutes) and `--output output/als_recommender/recs`: CV RMSE per grid
  point, test RMSE, top 5 for the first users, then the first rows of the saved CSV.
