# 3. als_recommender: movie recommender (MLlib ALS)
- **Data:** MovieLens-small `movies.csv` (9,742) and `ratings.csv` (100,836).
- **Tasks:** join, 80/20 split, ALS (explicit, `coldStartStrategy="drop"`), grid over rank/regParam with
  CrossValidator, RMSE on test, top-5 `recommendForAllUsers` exploded to rows. Use a small grid locally.
- **Deps group:** `spark`. **Status:** skeleton.
