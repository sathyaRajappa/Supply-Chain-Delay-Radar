"""Creates synthetic (fake) data for the Delay Radar project."""
import csv
import random
from datetime import date, timedelta
from pathlib import Path

random.seed(42)  # same data on every run
OUT = Path("data")
OUT.mkdir(exist_ok=True)
TODAY = date(2026, 12, 29)
START = date(2025, 1, 1)


def save(name, rows):
    with open(OUT / name, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    print(f"{name}: {len(rows)} rows")


# 1. Ports: id, name, country, normal waiting days, busy months
PORTS = [
    ("P01", "Shanghai", "China", 2, [1, 2, 10]),
    ("P02", "Shenzhen", "China", 2, [1, 9, 10]),
    ("P03", "Chennai", "India", 2, [10, 11, 12]),
    ("P04", "Mumbai", "India", 3, [6, 7, 8]),
    ("P05", "Singapore", "Singapore", 1, [12]),
    ("P06", "Rotterdam", "Netherlands", 1, [11, 12]),
    ("P07", "Jebel Ali", "UAE", 1, [3]),
    ("P08", "Los Angeles", "USA", 3, [8, 9, 10]),
]
save("ports.csv", [dict(port_id=p[0], port_name=p[1], country=p[2],
                        avg_waiting_days=p[3]) for p in PORTS])

# 2. Suppliers. Every fifth one is often late (hidden from the data).
suppliers, late_chance = [], {}
for i in range(1, 31):
    sid = f"S{i:03d}"
    port = random.choice(PORTS)
    bad = i % 5 == 0
    late_chance[sid] = 0.35 if bad else random.uniform(0.05, 0.15)
    suppliers.append(dict(supplier_id=sid, supplier_name=f"Supplier {i:02d}",
                          country=port[2], rating=random.randint(2, 3) if bad else random.randint(3, 5),
                          home_port=port[0]))

# Rating changes, used later for SCD Type 2
updates = [dict(supplier_id=s["supplier_id"], new_rating=max(1, s["rating"] - 2),
                change_date=date(2026, random.randint(1, 11), 1).isoformat())
           for s in random.sample(suppliers, 6)]
save("supplier_rating_updates.csv", updates)

# 3. Weather: storm level 0-10 for each route and day
routes = sorted({(s["home_port"], d[0]) for s in suppliers for d in PORTS if d[0] != s["home_port"]})
storms, weather = {}, []
for origin, dest in routes:
    for n in range((TODAY - START).days + 1):
        day = START + timedelta(n)
        high = random.random() < (0.15 if day.month in (6, 7, 10, 11) else 0.04)
        level = random.randint(7, 10) if high else random.randint(0, 5)
        storms[(origin, dest, day)] = level
        weather.append(dict(origin_port_id=origin, destination_port_id=dest,
                            weather_date=day.isoformat(), storm_level=level))
save("weather.csv", weather)

# Customers (fake people and companies, never real personal data)
CITIES = [("Chennai", "India"), ("Mumbai", "India"), ("Dubai", "UAE"),
          ("Singapore", "Singapore"), ("Hamburg", "Germany"), ("Chicago", "USA")]
customers = []
for i in range(1, 1001):
    city, country = random.choice(CITIES)
    customers.append(dict(customer_id=f"C{i:04d}", customer_name=f"Customer {i:04d}",
                          city=city, country=country,
                          tier=random.choice(["Gold", "Silver", "Bronze"]),
                          email=f"customer{i:04d}@example.com"))
save("customers.csv", customers)

# 4. Shipments. Delays are CAUSED by supplier, busy port and storm.
busy = {p[0]: p[4] for p in PORTS}
shipments = []
for i in range(1, 50001):
    s = random.choice(suppliers)
    origin = s["home_port"]
    dest = random.choice([p[0] for p in PORTS if p[0] != origin])
    ship = START + timedelta(random.randint(0, (TODAY - START).days))
    promised = ship + timedelta(random.randint(7, 30))

    chance = late_chance[s["supplier_id"]]
    if ship.month in busy[origin]:
        chance += 0.20
    if storms[(origin, dest, ship)] >= 7:
        chance += 0.30
    late_days = random.randint(1, 10) if random.random() < chance else 0
    actual = promised + timedelta(late_days)

    shipments.append(dict(
        shipment_id=f"SH{i:05d}", supplier_id=s["supplier_id"],
        customer_id=random.choice(customers)["customer_id"],
        origin_port_id=origin, destination_port_id=dest,
        ship_date=ship.isoformat(), promised_date=promised.isoformat(),
        actual_date=actual.isoformat() if actual <= TODAY else "",  # blank = not arrived
        shipment_value=random.randint(1000, 50000)))

# 5. Make the data messy on purpose, for the Silver layer
for row in random.sample(shipments, 500):
    row["shipment_value"] = -row["shipment_value"]
for row in random.sample(shipments, 500):
    row["shipment_id"] = ""
for row in random.sample(shipments, 2000):
    row["ship_date"] = date.fromisoformat(row["ship_date"]).strftime("%d/%m/%Y")
shipments += [dict(r) for r in random.sample(shipments, 1000)]  # duplicates
save("shipments.csv", shipments)

variants = {"China": ["china", "CHN"], "India": ["india", "IND "], "USA": ["U.S.A", "United States"]}
for row in suppliers:
    if row["country"] in variants and random.random() < 0.5:
        row["country"] = random.choice(variants[row["country"]])
save("suppliers.csv", suppliers)