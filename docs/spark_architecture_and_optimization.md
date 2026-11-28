# Tasks 6 and 7: Execution plan, DAG, lazy evaluation and optimisation

## Lazy evaluation
Transformations on a DataFrame (`filter`, `withColumn`, `groupBy`, `agg`, `orderBy`) only build a **logical plan**. Nothing is read or computed. The program shows this: building a 3-step query takes a few milliseconds, while `collect()` (an **action**) does the real work. Other actions: `show`, `count`, `write`.

## What happens when an action runs
1. **Unresolved logical plan** - the query as you wrote it (column names not yet checked).
2. **Analysed logical plan** - the catalog resolves column names and data types.
3. **Optimised logical plan** - Catalyst applies rule-based optimisations (below).
4. **Physical plans** - Spark proposes physical strategies and picks one (cost-based where statistics exist).
5. **Code generation** - Tungsten compiles stages into Java bytecode (whole-stage codegen, the `*(1)` markers in the plan).
6. **Execution** - the plan becomes RDD jobs: the DAG Scheduler cuts it into **stages** at shuffle (`Exchange`) boundaries, and tasks run per partition on executors.

`explain(true)` prints steps 1-4. The Spark UI shows the executed result.

## Catalyst optimisations visible in this project
| Optimisation | Where to see it in the output |
|---|---|
| **Column pruning** | `ReadSchema` lists only the columns the query uses (not all 7) |
| **Predicate pushdown** | `PushedFilters: [IsNotNull(...), GreaterThan(...)]` on the `FileScan csv` line |
| **Filter combining** | Two separate `.filter()` calls become one `Filter ... AND ...` in the optimised plan |
| **Constant folding** | `lit(2) * lit(5)` appears as `10 AS rate_x` |
| **Projection pushdown / reordering** | The `Filter` sits directly above the scan, below the aggregation |
| **Partial aggregation** | Two `HashAggregate` nodes: a `partial_sum` before the shuffle and a final `sum` after it |

## Reading the DAG in the Spark UI (http://localhost:4040 while the program is paused)
- **SQL / DataFrame tab**: click a query to see the graph of the physical plan (Scan -> Filter -> Project -> HashAggregate -> Exchange -> HashAggregate -> Sort). Each `Exchange` is a shuffle.
- **Jobs tab**: one job per action. Click a job for the **DAG Visualization**.
- **Stages tab**: each stage corresponds to the work between two shuffles.
- Screenshot at least: the SQL plan graph of the `query` in Task 6, a job's DAG Visualization, and the Stages list.

## Adaptive Query Execution (AQE)
The physical plan starts with `AdaptiveSparkPlan isFinalPlan=false`. With AQE (on by default in Spark 3.2+) Spark re-optimises at run time using real statistics, for example coalescing small shuffle partitions, switching join strategies, and handling skew. After the query finishes, the SQL tab shows the final plan.

## How Spark distributes the work (architecture recap)
The **driver** builds the plan and the DAG; the **cluster manager** grants **executors** on worker nodes; each stage is split into **tasks**, one per data partition; shuffles move data between executors for `groupBy`/`orderBy`. Here `local[*]` runs everything on your machine with threads acting as executors. On a real cluster only the master URL changes.
