"""
Generates two messy, overlapping "customer" source files to simulate the
cross-source entity-matching problem: same real-world entities, inconsistent
names/addresses/formatting, no shared key.
Free, local, no external data needed.
"""
import csv
import random

random.seed(42)

first_names = ["James", "Maria", "Ahmed", "Chen", "Sofia", "Liam", "Fatima", "Noah", "Elena", "Yusuf"]
last_names = ["Smith", "Garcia", "Khan", "Wang", "Rossi", "Muller", "Silva", "Kowalski", "Dubois", "Ivanov"]
streets = ["Main St", "Oak Ave", "Church Rd", "Elm St", "Park Lane", "High St", "Station Rd"]
cities = ["Madrid", "London", "Berlin", "Paris", "Lisbon", "Milan", "Warsaw"]

def make_entity(i):
    fn = random.choice(first_names)
    ln = random.choice(last_names)
    street_num = random.randint(1, 200)
    street = random.choice(streets)
    city = random.choice(cities)
    return {
        "entity_id": i,
        "first_name": fn,
        "last_name": ln,
        "address": f"{street_num} {street}",
        "city": city,
    }

def messy_variant(entity, source_id_prefix):
    """Create a noisy variant of the same real-world entity for the second source."""
    fn, ln = entity["first_name"], entity["last_name"]
    variants = [
        f"{fn} {ln}",
        f"{fn[0]}. {ln}",
        f"{ln}, {fn}",
        f"{fn.upper()} {ln.upper()}",
    ]
    name = random.choice(variants)
    address = entity["address"]
    if random.random() < 0.3:
        address = address.replace("St", "Street").replace("Ave", "Avenue").replace("Rd", "Road")
    return {
        "source_customer_id": f"{source_id_prefix}{entity['entity_id']:04d}",
        "full_name": name,
        "address_line": address,
        "city": entity["city"] if random.random() > 0.1 else entity["city"].upper(),
    }

N = 500
entities = [make_entity(i) for i in range(N)]

# Source A: CRM export style
with open("data/raw/source_a_crm.csv", "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=["customer_ref", "first_name", "last_name", "street_address", "city_name"])
    writer.writeheader()
    for e in entities:
        writer.writerow({
            "customer_ref": f"CRM{e['entity_id']:04d}",
            "first_name": e["first_name"],
            "last_name": e["last_name"],
            "street_address": e["address"],
            "city_name": e["city"],
        })

# Source B: billing system export, only ~85% overlap with source A, messier formatting
overlap = random.sample(entities, int(N * 0.85))
extra = [make_entity(i) for i in range(N, N + 60)]  # entities only in source B
with open("data/raw/source_b_billing.csv", "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=["source_customer_id", "full_name", "address_line", "city"])
    writer.writeheader()
    for e in overlap + extra:
        row = messy_variant(e, "BIL")
        writer.writerow(row)

print(f"Generated {N} entities in source A, {len(overlap) + len(extra)} rows in source B ({len(overlap)} overlapping).")
