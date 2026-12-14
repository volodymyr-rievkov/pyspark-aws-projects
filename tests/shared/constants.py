from pyspark_aws_projects.student_rdd.models import StudentReport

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
