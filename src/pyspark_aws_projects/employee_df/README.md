# 2. employee_df: Employee Data Analysis (DataFrame API)
- **Data:** `OfficeDataProject.csv` (1000 rows; `employee_id,employee_name,department,state,salary,age,bonus`).
- **Tasks:** employee/department counts and names; per department, state and state+department; min/max salary per
  department sorted; NY Finance staff with bonus above the NY average; +500 salary if age > 45; save age > 45 rows.
- **Deps group:** `spark`. **Status:** implemented.
- **Run:** `uv run python -m pyspark_aws_projects.employee_df data/OfficeDataProject.csv [--output out/seniors]` prints
  the text report and, with `--output`, saves the age > 45 rows as CSV. Needs Java 17+ (and winutils + `HADOOP_HOME`
  on Windows for `--output`). Spec: `specs/employee-df/SPEC.md`.

## Presentation demo
```
bash src/pyspark_aws_projects/employee_df/demo.sh
```
- Runs the report on `data/OfficeDataProject.csv` with `--output output/employee_df/seniors`, then prints the
  first rows of the saved age > 45 CSV.
