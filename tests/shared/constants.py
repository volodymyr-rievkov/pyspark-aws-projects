from pyspark_aws_projects.als_recommender.models import RecommenderReport
from pyspark_aws_projects.als_recommender.tuning import Tuning
from pyspark_aws_projects.cdc.models import DELETE, INSERT, UPDATE, OpCounts
from pyspark_aws_projects.employee_df.models import EmployeeReport, SalaryRange
from pyspark_aws_projects.streaming.models import WordCountReport
from pyspark_aws_projects.student_rdd.models import StudentReport
from tests.shared.factories.als import GridResultFactory, MovieFactory, RatingFactory, RecommendationFactory
from tests.shared.factories.cdc import ChangeFactory, PersonFactory, RunSummaryFactory
from tests.shared.factories.employee import EmployeeFactory
from tests.shared.factories.etl_postgres import WordSummaryFactory
from tests.shared.factories.words import WordCountFactory

# Answers for the real StudentData.csv (see specs/student-rdd/SPEC.md, reference answers).
STUDENT_REFERENCE_REPORT = StudentReport(
    total_students=1000,
    total_marks_by_gender={"Female": 29636, "Male": 30461},
    passed=630,
    failed=370,
    students_per_course={"Cloud": 192, "DB": 157, "DSA": 176, "MVC": 157, "OOP": 152, "PF": 166},
    total_marks_per_course={"Cloud": 11443, "DB": 9270, "DSA": 10950, "MVC": 9585, "OOP": 8916, "PF": 9933},
    average_marks_per_course={
        "Cloud": 59.5990,
        "DB": 59.0446,
        "DSA": 62.2159,
        "MVC": 61.0510,
        "OOP": 58.6579,
        "PF": 59.8373,
    },
    marks_range_per_course={
        "Cloud": (20, 99),
        "DB": (20, 98),
        "DSA": (20, 99),
        "MVC": (22, 99),
        "OOP": (20, 99),
        "PF": (20, 99),
    },
    average_age_by_gender={"Female": 28.4890, "Male": 28.5230},
)

# Hand-computed sample for employee_df (see specs/employee-df/SPEC.md, sample set). Keep the list order.
EMPLOYEE_SAMPLE = [
    EmployeeFactory.build(
        employee_id=1005, employee_name="Ann Lee", department="Finance", state="NY", salary=3000, age=30, bonus=700
    ),
    EmployeeFactory.build(
        employee_id=1002, employee_name="Bob Ray", department="Finance", state="NY", salary=4000, age=45, bonus=1500
    ),
    EmployeeFactory.build(
        employee_id=1007, employee_name="Cid Fox", department="Finance", state="NY", salary=5000, age=46, bonus=1800
    ),
    EmployeeFactory.build(
        employee_id=1003, employee_name="Dan Cho", department="Finance", state="NY", salary=3500, age=28, bonus=1600
    ),
    EmployeeFactory.build(
        employee_id=1001, employee_name="Dee Kim", department="HR", state="NY", salary=6000, age=50, bonus=1900
    ),
    EmployeeFactory.build(
        employee_id=1004, employee_name="Eve Poe", department="Finance", state="CA", salary=6000, age=25, bonus=2000
    ),
    EmployeeFactory.build(
        employee_id=1006, employee_name="Fay Orr", department="HR", state="CA", salary=2000, age=46, bonus=600
    ),
    EmployeeFactory.build(
        employee_id=1008, employee_name="Gus Ivy", department="Sales", state="CA", salary=4500, age=40, bonus=800
    ),
]
EMPLOYEE_SAMPLE_REPORT = EmployeeReport(
    total_employees=8,
    departments=["Finance", "HR", "Sales"],
    employees_per_department={"Finance": 5, "HR": 2, "Sales": 1},
    employees_per_state={"CA": 3, "NY": 5},
    employees_per_state_and_department={
        ("CA", "Finance"): 1,
        ("CA", "HR"): 1,
        ("CA", "Sales"): 1,
        ("NY", "Finance"): 4,
        ("NY", "HR"): 1,
    },
    salary_ranges=[SalaryRange("Sales", 4500, 4500), SalaryRange("HR", 2000, 6000), SalaryRange("Finance", 3000, 6000)],
    average_bonus=1500.0,
    bonus_above_average=[EMPLOYEE_SAMPLE[3], EMPLOYEE_SAMPLE[2]],
    raised_employees=3,
    total_salary=34000,
    total_salary_after_raise=35500,
)

# Answers for the real OfficeDataProject.csv (see specs/employee-df/SPEC.md, reference answers).
EMPLOYEE_REFERENCE_REPORT = EmployeeReport(
    total_employees=1000,
    departments=["Accounts", "Finance", "HR", "Marketing", "Purchasing", "Sales"],
    employees_per_department={
        "Accounts": 162,
        "Finance": 162,
        "HR": 171,
        "Marketing": 170,
        "Purchasing": 166,
        "Sales": 169,
    },
    employees_per_state={"AK": 209, "CA": 205, "LA": 205, "NY": 173, "WA": 208},
    employees_per_state_and_department={
        (state, department): count
        for state, counts in {
            "AK": (37, 37, 25, 42, 30, 38),
            "CA": (35, 35, 28, 33, 32, 42),
            "LA": (29, 29, 41, 26, 45, 35),
            "NY": (34, 31, 30, 30, 21, 27),
            "WA": (27, 30, 47, 39, 38, 27),
        }.items()
        for department, count in zip(
            ("Accounts", "Finance", "HR", "Marketing", "Purchasing", "Sales"), counts, strict=True
        )
    },
    salary_ranges=[
        SalaryRange("Accounts", 1007, 9890),
        SalaryRange("Finance", 1006, 9899),
        SalaryRange("Marketing", 1031, 9974),
        SalaryRange("HR", 1013, 9982),
        SalaryRange("Sales", 1103, 9982),
        SalaryRange("Purchasing", 1105, 9985),
    ],
    average_bonus=1251.3468208092486,
    bonus_above_average=[],  # the 17 employees are checked by id, see EMPLOYEE_REFERENCE_BONUS_IDS
    raised_employees=166,
    total_salary=5329944,
    total_salary_after_raise=5412944,
)
EMPLOYEE_REFERENCE_BONUS_IDS = [
    1035, 1073, 1082, 1087, 1100, 1127, 1161, 1175, 1180, 1215, 1220, 1342, 1414, 1660, 1737, 1738, 1815,
]  # fmt: skip

# Small grid for the Spark-backed tests: 1 block keeps each ALS fit fast (see specs/als-recommender/SPEC.md §3).
TEST_TUNING = Tuning(ranks=(2, 3), reg_params=(0.1,), folds=2, blocks=1)

# Hand-made report for format_report (see specs/als-recommender/SPEC.md §7.4). User 11 is the fourth user: not shown.
ALS_SAMPLE_REPORT = RecommenderReport(
    ratings=38,
    users=6,
    movies=7,
    seed=42,
    train_ratings=30,
    test_ratings=8,
    folds=2,
    grid=[GridResultFactory.build(rank=2, rmse=1.83064), GridResultFactory.build(rank=3, rmse=2.01449)],
    best=GridResultFactory.build(rank=2, rmse=1.83064),
    test_predictions=6,
    test_rmse=2.76104,
    recommendations=[
        RecommendationFactory.build(user_id=1, movie_id=4, title="Movie 4", predicted_rating=4.587),
        RecommendationFactory.build(user_id=1, movie_id=6, title='Movie "Six", Part 2', predicted_rating=2.426),
        RecommendationFactory.build(user_id=2, movie_id=7, title=None, predicted_rating=3.0),
        RecommendationFactory.build(user_id=10, movie_id=1, title="Movie 1", predicted_rating=5.554),
        RecommendationFactory.build(user_id=11, movie_id=2, title="Movie 2", predicted_rating=0.5),
    ],
)

# Integration sample (SPEC §7.4): users 1-6 rate movies 1-6; users 1 and 2 also rate movie 7, which has no title.
ALS_SAMPLE_RATINGS = [
    RatingFactory.build(user_id=user, movie_id=movie, rating=float((user * movie) % 5 + 1), timestamp=964982703)
    for user in range(1, 7)
    for movie in range(1, 7)
] + [
    RatingFactory.build(user_id=1, movie_id=7, rating=4.5, timestamp=964982703),
    RatingFactory.build(user_id=2, movie_id=7, rating=2.5, timestamp=964982703),
]
ALS_SAMPLE_MOVIES = [
    MovieFactory.build(movie_id=movie, title=f"Movie {movie}" if movie < 6 else 'Movie "Six", Part 2', genres="Drama")
    for movie in range(1, 7)
]

# Reference answers for the real MovieLens-small files (SPEC §9; 10 blocks, seed 42).
REFERENCE_TUNING = Tuning(ranks=(10,), reg_params=(0.1,), folds=2)
ALS_REFERENCE_RATINGS = 100836
ALS_REFERENCE_USERS = 610
ALS_REFERENCE_MOVIES = 9724
ALS_REFERENCE_TRAIN = 80578
ALS_REFERENCE_TEST = 20258
ALS_REFERENCE_TEST_PREDICTIONS = 19437
ALS_REFERENCE_TEST_RMSE = 0.8735979861750386
ALS_REFERENCE_RECOMMENDATIONS = 3050

STREAMING_SAMPLE_REPORT = WordCountReport(
    lines_read=4,
    counts=[
        WordCountFactory.build(word="Mic", count=3),
        WordCountFactory.build(word="Apple", count=2),
        WordCountFactory.build(word="Bag", count=1),
        WordCountFactory.build(word="mic", count=1),
    ],
)

STREAMING_SAMPLE_FILES = {
    "a.txt": b"Mic Apple\n  Mic\tmic\n\nApple.\r\n",
    "b.txt": b"Bag Mic\n",
    "_ignored.txt": b"Hidden\n",
    ".hidden.txt": b"Hidden\n",
    "sub/c.txt": b"Sub\n",
}
STREAMING_SAMPLE_COUNTS = [
    WordCountFactory.build(word="Mic", count=3),
    WordCountFactory.build(word="Apple", count=1),
    WordCountFactory.build(word="Apple.", count=1),
    WordCountFactory.build(word="Bag", count=1),
    WordCountFactory.build(word="mic", count=1),
]
STREAMING_REFERENCE_COUNTS = [
    WordCountFactory.build(word="Chair", count=15),
    WordCountFactory.build(word="Apple", count=10),
    WordCountFactory.build(word="Mic", count=10),
    WordCountFactory.build(word="Bag", count=5),
    WordCountFactory.build(word="Book", count=5),
    WordCountFactory.build(word="Laptop", count=5),
    WordCountFactory.build(word="Mobile", count=5),
]

# Sample for etl_postgres (see specs/etl-postgres/SPEC.md, sample sets): 4 lines, 6 words, 4 distinct; top 3 summarized.
ETL_SAMPLE_TEXT = b"the cat  the\r\nThe\tdog\n\ncat\n"
ETL_SAMPLE_SUMMARY = WordSummaryFactory.build()

# Answers for the real etl_postgres WordData.txt (see specs/etl-postgres/SPEC.md, reference answers).
ETL_REFERENCE_SUMMARY = WordSummaryFactory.build(
    lines_read=197,
    total_words=2444,
    distinct_words=361,
    top=[
        WordCountFactory.build(word="to", count=88),
        WordCountFactory.build(word="a", count=76),
        WordCountFactory.build(word="the", count=76),
        WordCountFactory.build(word="was", count=44),
        WordCountFactory.build(word="he", count=40),
        WordCountFactory.build(word="is", count=40),
        WordCountFactory.build(word="it", count=36),
        WordCountFactory.build(word="The", count=32),
        WordCountFactory.build(word="He", count=28),
        WordCountFactory.build(word="and", count=28),
    ],
)

# The moto service of docker-compose.test.yaml; the values are the cdc entries of .env.example.
MOTO_ENDPOINT = "http://localhost:5000"
MOTO_ENV = {
    "AWS_ENDPOINT_URL": MOTO_ENDPOINT,
    "AWS_ACCESS_KEY_ID": "testing",
    "AWS_SECRET_ACCESS_KEY": "testing",
    "AWS_DEFAULT_REGION": "us-east-1",
}

# Sample for cdc (specs/cdc/SPEC.md §7.3): 4 initial rows and the course's 6 change statements.
CDC_SAMPLE_DUMP = """CREATE SCHEMA ahmad_schema;
CREATE TABLE ahmad_schema.Persons (
    PersonID int,
    FullName varchar(255),
    City varchar(255),
    PRIMARY KEY (PersonID)
);
INSERT INTO ahmad_schema.Persons VALUES (7,'Rosa Huff','Phoenix');
INSERT INTO ahmad_schema.Persons VALUES (8,'Clayton Jennings','Denver');
INSERT INTO ahmad_schema.Persons VALUES (10,'Jack Hicks','Houston');
INSERT INTO ahmad_schema.Persons VALUES (11,'Francis Davidson','Austin');

Select * from ahmad_schema.Persons where City like "Denver";

///////////////////// Commands for CDC
Select * from ahmad_schema.Persons
update ahmad_schema.Persons set FullName = 'ABC XYZ' where PersonId = 7;
INSERT INTO ahmad_schema.Persons VALUES (130,'Alica Bing','New York');
INSERT INTO ahmad_schema.Persons VALUES (131,'Malinda Bing','Detroit');
INSERT INTO ahmad_schema.Persons VALUES (132,'Chandler Bing','Portland');
update ahmad_schema.Persons set FullName = 'ABC XYZ' where PersonId = 8;
DELETE FROM ahmad_schema.Persons where PersonId = 10;
"""
CDC_SAMPLE_LOAD_CSV = """7,Rosa Huff,Phoenix
8,Clayton Jennings,Denver
10,Jack Hicks,Houston
11,Francis Davidson,Austin
"""
CDC_SAMPLE_CHANGES_CSV = """U,7,ABC XYZ,Phoenix
I,130,Alica Bing,New York
I,131,Malinda Bing,Detroit
I,132,Chandler Bing,Portland
U,8,ABC XYZ,Denver
D,10,Jack Hicks,Houston
"""
CDC_SAMPLE_LOAD = [
    PersonFactory.build(id=7, full_name="Rosa Huff", city="Phoenix"),
    PersonFactory.build(id=8, full_name="Clayton Jennings", city="Denver"),
    PersonFactory.build(id=10, full_name="Jack Hicks", city="Houston"),
    PersonFactory.build(id=11, full_name="Francis Davidson", city="Austin"),
]
CDC_SAMPLE_CHANGES = [
    ChangeFactory.build(op=UPDATE, person=PersonFactory.build(id=7, full_name="ABC XYZ", city="Phoenix")),
    ChangeFactory.build(op=INSERT, person=PersonFactory.build(id=130, full_name="Alica Bing", city="New York")),
    ChangeFactory.build(op=INSERT, person=PersonFactory.build(id=131, full_name="Malinda Bing", city="Detroit")),
    ChangeFactory.build(op=INSERT, person=PersonFactory.build(id=132, full_name="Chandler Bing", city="Portland")),
    ChangeFactory.build(op=UPDATE, person=PersonFactory.build(id=8, full_name="ABC XYZ", city="Denver")),
    ChangeFactory.build(op=DELETE, person=PersonFactory.build(id=10, full_name="Jack Hicks", city="Houston")),
]

# The change-file run of specs/cdc/SPEC.md §7.3 (RunSummaryFactory default).
CDC_SAMPLE_RUN = RunSummaryFactory.build()
# The merge of CDC_SAMPLE_LOAD with CDC_SAMPLE_CHANGES (specs/cdc/SPEC.md §7.3), sorted by id.
CDC_SAMPLE_RESULT = [
    PersonFactory.build(id=7, full_name="ABC XYZ", city="Phoenix"),
    PersonFactory.build(id=8, full_name="ABC XYZ", city="Denver"),
    PersonFactory.build(id=11, full_name="Francis Davidson", city="Austin"),
    PersonFactory.build(id=130, full_name="Alica Bing", city="New York"),
    PersonFactory.build(id=131, full_name="Malinda Bing", city="Detroit"),
    PersonFactory.build(id=132, full_name="Chandler Bing", city="Portland"),
]
CDC_SAMPLE_SNAPSHOT_CSV = """id,full_name,city
7,ABC XYZ,Phoenix
8,ABC XYZ,Denver
11,Francis Davidson,Austin
130,Alica Bing,New York
131,Malinda Bing,Detroit
132,Chandler Bing,Portland
"""

# The edge set of specs/cdc/SPEC.md §7.3: repeated ids, I on an existing id, U/D on a missing id, a quoted comma.
CDC_EDGE_CURRENT_CSV = """1,Ann,Oslo
2,Bob,Rome
3,"Cy, Jr",Kyiv
"""
CDC_EDGE_CHANGES_CSV = """U,1,Ann B,Oslo
I,4,Dan,Lima
U,4,Dan X,Lima
D,2,Bob,Rome
I,2,Bob2,Rome
D,9,Zed,Nowhere
U,8,Eve,Bern
D,3,"Cy, Jr",Kyiv
"""
CDC_EDGE_RESULT = [
    PersonFactory.build(id=1, full_name="Ann B", city="Oslo"),
    PersonFactory.build(id=2, full_name="Bob2", city="Rome"),
    PersonFactory.build(id=4, full_name="Dan X", city="Lima"),
    PersonFactory.build(id=8, full_name="Eve", city="Bern"),
]
CDC_EDGE_OP_COUNTS = OpCounts(inserts=2, updates=3, deletes=3)
