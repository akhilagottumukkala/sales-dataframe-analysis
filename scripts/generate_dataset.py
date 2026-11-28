"""
Generates data/sales_data.csv - synthetic retail sales transactions (INR).
Columns: TransactionID, ProductName, Category, StoreLocation, QuantitySold, UnitPrice, TransactionDate
A small share of rows is deliberately dirty (blanks, negative/zero/text numbers, bad dates, duplicates)
so that Task 3 ("identify missing or invalid values") has something real to find.
Run:  python3 scripts/generate_dataset.py
"""
import csv, random, datetime

random.seed(2026)

CATALOG = {
    "Electronics":     [("Laptop", 55000), ("Smartphone", 22000), ("Wireless Earbuds", 3200),
                        ("Smart Watch", 8500), ("Bluetooth Speaker", 2800), ("LED Monitor", 12500)],
    "Home Appliances": [("Mixer Grinder", 3800), ("Microwave Oven", 9500), ("Air Fryer", 6500),
                        ("Vacuum Cleaner", 7800), ("Electric Kettle", 1400)],
    "Grocery":         [("Basmati Rice 5kg", 650), ("Olive Oil 1L", 780), ("Green Tea Box", 320),
                        ("Almonds 1kg", 900), ("Dark Chocolate Pack", 250)],
    "Clothing":        [("Cotton Shirt", 1200), ("Denim Jeans", 2200), ("Running Shoes", 3500),
                        ("Winter Jacket", 4800), ("Kurta Set", 2600)],
    "Furniture":       [("Office Chair", 7500), ("Study Table", 6200), ("Bookshelf", 8800), ("Sofa Set", 32000)],
    "Stationery":      [("Notebook Pack", 350), ("Gel Pen Box", 220), ("Backpack", 1800), ("Desk Organizer", 650)],
}
LOCATIONS = ["Mumbai", "Delhi", "Bengaluru", "Chennai", "Hyderabad", "Kolkata", "Pune"]
LOC_WEIGHT = [18, 17, 16, 12, 12, 9, 8]
START, END = datetime.date(2025, 1, 1), datetime.date(2026, 10, 31)
N = 3000

products = [(c, p, price) for c, items in CATALOG.items() for p, price in items]

def qty_for(price):
    if price >= 20000: return random.randint(1, 2)
    if price >= 5000:  return random.randint(1, 4)
    if price >= 1000:  return random.randint(1, 6)
    return random.randint(1, 15)

rows = []
for i in range(N):
    cat, prod, base = random.choice(products)
    rows.append({
        "TransactionID": f"TXN{100001 + i}",
        "ProductName": prod,
        "Category": cat,
        "StoreLocation": random.choices(LOCATIONS, LOC_WEIGHT)[0],
        "QuantitySold": str(qty_for(base)),
        "UnitPrice": f"{base * random.uniform(0.95, 1.05):.2f}",
        "TransactionDate": (START + datetime.timedelta(days=random.randint(0, (END - START).days))).isoformat(),
    })

# ---- inject dirty data into distinct rows ----
idx = random.sample(range(N), 90)
def take(n):
    global idx
    out, idx = idx[:n], idx[n:]
    return out

for i in take(10): rows[i]["ProductName"] = ""            # missing product
for i in take(6):  rows[i]["Category"] = ""               # missing category
for i in take(8):  rows[i]["StoreLocation"] = ""          # missing location
for i in take(5):  rows[i]["QuantitySold"] = ""           # missing quantity
for i in take(7):  rows[i]["UnitPrice"] = ""              # missing price
for i in take(6):  rows[i]["QuantitySold"] = str(-random.randint(1, 5))   # negative quantity
for i in take(4):  rows[i]["QuantitySold"] = "0"          # zero quantity
for i in take(3):  rows[i]["QuantitySold"] = "two"        # text in numeric column
for i in take(4):  rows[i]["UnitPrice"] = f"-{random.randint(100, 900)}.00"  # negative price
for i in take(5):  rows[i]["UnitPrice"] = "N/A"           # text in numeric column
for i in take(2):  rows[i]["UnitPrice"] = "0.00"          # zero price
for i, bad in zip(take(8), ["2025-13-45", "31-02-2025", "not available", "2026-02-30",
                            "00-00-0000", "2025/07/09", "yesterday", "2025-00-10"]):
    rows[i]["TransactionDate"] = bad                      # invalid dates

# 12 exact duplicate transactions (copies of rows that were not made dirty above)
dirty_ids = set()
for r in rows:
    if "" in r.values() or r["QuantitySold"] in ("0", "two") or r["QuantitySold"].startswith("-") \
       or r["UnitPrice"] in ("N/A", "0.00") or r["UnitPrice"].startswith("-") \
       or not r["TransactionDate"][:4].isdigit() or r["TransactionDate"] in (
           "2025-13-45", "2026-02-30", "2025/07/09", "2025-00-10"):
        dirty_ids.add(r["TransactionID"])
good = [r for r in rows if r["TransactionID"] not in dirty_ids]
rows += [dict(r) for r in random.sample(good, 12)]
random.shuffle(rows)

with open("data/sales_data.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0].keys()), lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
print("Wrote data/sales_data.csv with", len(rows), "rows")
