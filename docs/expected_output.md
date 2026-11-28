# Expected results (verified by running the same logic in PySpark and independently with pandas)

## Data quality (Task 3b)
- Raw rows: **3012**, columns: 7
- Missing values per column: ProductName **10**, Category **6**, StoreLocation **8**, QuantitySold **5**, UnitPrice **7**, TransactionID 0, TransactionDate 0
- Invalid values: quantity **13**, price **11**, date **8**
- Rows with missing values: **36** | with invalid values: **32** | with either: **68**
- Duplicated TransactionIDs: **12**
- Clean rows after removing missing, invalid and duplicate rows: **2932**

## Revenue by category (Task 3d, Rs.)
| Category | Revenue |
|---|---|
| Electronics | 19,769,363.08 |
| Furniture | 10,116,042.03 |
| Home Appliances | 8,045,093.75 |
| Clothing | 4,748,090.63 |
| Grocery | 2,390,588.59 |
| Stationery | 1,495,814.59 |

## Top five best-selling products by units (Task 3e)
Basmati Rice 5kg (870), Olive Oil 1L (864), Dark Chocolate Pack (849), Green Tea Box (834), Gel Pen Box (807)

Bonus, top five by revenue: Laptop (8,101,243.35), Sofa Set (5,303,778.36), LED Monitor (3,621,791.23), Smartphone (3,539,242.40), Smart Watch (2,510,608.83)

## Location-wise revenue (Task 3f, Rs.)
| Location | Revenue | Transactions |
|---|---|---|
| Mumbai | 8,926,949.38 | 583 |
| Bengaluru | 8,565,596.85 | 516 |
| Delhi | 8,270,006.06 | 540 |
| Hyderabad | 6,407,065.41 | 397 |
| Chennai | 6,293,418.61 | 390 |
| Pune | 4,216,518.81 | 243 |
| Kolkata | 3,885,437.55 | 263 |

## Transactions above Rs.10,000 (Task 3g)
**1386** transactions. The largest is a Laptop order of Rs.115,333.84 (TXN101977, Kolkata).

## Task 7 GST example (quantity > 2, 18%, by location)
Mumbai 783,770.20 | Delhi 777,359.34 | Bengaluru 731,680.19 | Chennai 594,867.27 | Hyderabad 593,283.65 | Pune 338,558.19 | Kolkata 332,053.87
(Spark rounds each row before summing, so a plain-arithmetic check may differ by a few paise.)

## Things that will differ on your machine
- Timings (ms) in Tasks 5 and 7.
- Expression ids such as `#4541` and `plan_id` in `explain()` output.
- The Task 6 totals come from the raw file read with an explicit schema, so they include dirty rows and a `NULL` category; they will not equal the cleaned revenue above.
