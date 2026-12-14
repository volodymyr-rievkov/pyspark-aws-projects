from pyspark.sql.types import IntegerType, StringType, StructField, StructType

EMPLOYEE_ID = "employee_id"
EMPLOYEE_NAME = "employee_name"
DEPARTMENT = "department"
STATE = "state"
SALARY = "salary"
AGE = "age"
BONUS = "bonus"
COLUMNS = (EMPLOYEE_ID, EMPLOYEE_NAME, DEPARTMENT, STATE, SALARY, AGE, BONUS)
HEADER = ",".join(COLUMNS)

EMPLOYEE_SCHEMA = StructType(
    [
        StructField(EMPLOYEE_ID, IntegerType()),
        StructField(EMPLOYEE_NAME, StringType()),
        StructField(DEPARTMENT, StringType()),
        StructField(STATE, StringType()),
        StructField(SALARY, IntegerType()),
        StructField(AGE, IntegerType()),
        StructField(BONUS, IntegerType()),
    ]
)
