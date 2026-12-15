# 1. student_rdd: Student Data Analysis (RDD API)
- **Data:** `StudentData.csv` (1000 rows; `age,gender,name,course,roll,marks,email`). Drop the header first.
- **Tasks:** count students; total marks by gender; passed/failed (pass = marks > 50); students, total, average and
  min/max marks per course; average age by gender.
- **Deps group:** `spark`. **Status:** implemented.
- **Run:** `uv run python -m pyspark_aws_projects.student_rdd data/StudentData.csv` prints an 8-line text report.
  Needs Java 17+. Spec: `specs/student-rdd/SPEC.md`.

## Presentation demo
```
bash src/pyspark_aws_projects/student_rdd/demo.sh
```
- Runs the report on `data/StudentData.csv`: student count, pass/fail, totals by gender and per-course stats.
