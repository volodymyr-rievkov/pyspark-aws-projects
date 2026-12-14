from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

USER_ID = "userId"
MOVIE_ID = "movieId"
RATING = "rating"  # the input rating, and ALS's name for the predicted score in recommendations
TIMESTAMP = "timestamp"
TITLE = "title"
GENRES = "genres"
PREDICTION = "prediction"  # ALS transform() output column
RECOMMENDATIONS = "recommendations"  # recommendForAllUsers() array column
RATINGS_COLUMNS = (USER_ID, MOVIE_ID, RATING, TIMESTAMP)
MOVIES_COLUMNS = (MOVIE_ID, TITLE, GENRES)
RECOMMENDATION_COLUMNS = (USER_ID, MOVIE_ID, TITLE, RATING)  # saved CSV column order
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
