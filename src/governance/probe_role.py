"""
Runs in Databricks as one role's test identity, and reports what it could and couldn't do.
Started by check_roles.py, which decides whether that is right. Prints one line of JSON.
"""
import json
import sys
from concurrent.futures import ThreadPoolExecutor

from databricks.sdk.runtime import spark

with open(sys.argv[1], encoding="utf-8") as f:
    questions = json.load(f)


def ask(item):
    name, statement = item
    try:
        return name, [[None if v is None else str(v) for v in row] for row in spark.sql(statement).collect()]
    except Exception as error:  # the refusal is the answer
        return name, str(error)[:300]


with ThreadPoolExecutor(8) as pool:
    print("ANSWERS " + json.dumps(dict(pool.map(ask, questions.items()))))
