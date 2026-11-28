# Task 5: RDD vs DataFrame

Both APIs answer the same question in this project: **revenue per category** (see section "TASK 5" of the program output).

## Data representation
| | RDD | DataFrame |
|---|---|---|
| What it is | Distributed collection of arbitrary objects (lines of text, `Row`s, case classes) | Distributed table of `Row`s with **named, typed columns** (a schema) |
| What Spark knows | Nothing about the inside of each element | Column names, data types, nullability |
| Example from this project | `lines.take(2)` returns raw CSV text; `clean.rdd.first()` returns a bare `Row` | `clean.printSchema()` lists 8 typed columns |
| In memory | Java/Python objects, serialised as-is | Tungsten binary format (compact, off-heap, cache friendly) |

## Processing
| | RDD | DataFrame |
|---|---|---|
| Programming style | Functional and low level: `map`, `reduceByKey` with your own lambdas | Declarative: `groupBy("category").agg(sum(...))` |
| Optimisation | None - Spark runs the lambdas exactly as written (a lambda is a black box) | **Catalyst** rewrites the plan: predicate pushdown, column pruning, filter combining, constant folding |
| Execution | Interpreted function calls per element | Physical plan + **whole-stage code generation** |
| Query plan visible? | Only the lineage (`toDebugString`) | Full plan with `explain(true)`, plus the SQL tab in the Spark UI |
| Python note (PySpark) | Every lambda runs in a Python worker process (slow) | Built-in expressions run inside the JVM (fast) |
| Schema errors | Found at run time, deep inside a task | Many caught when the plan is analysed |
| Best for | Unstructured data, custom low-level control | Structured data and analytics such as this assignment |

## What the timings mean
The program prints the time of the RDD version and the DataFrame version. With only about 3,000 rows the numbers are tiny and noisy, so they only *illustrate* the difference (the RDD path converts every row into an object first). Do not claim they prove the DataFrame is X times faster. The real advantage appears on large data, where Catalyst's pushdown and pruning skip work and Tungsten reduces memory and CPU cost.
