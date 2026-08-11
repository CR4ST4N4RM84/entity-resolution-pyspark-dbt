"""
PySpark entity-resolution job.

Ingests two disparate customer sources (CRM export, billing export) with no
shared key and inconsistent formatting, normalizes them, and generates a
common `resolved_entity_id` via fuzzy matching on name + address.

Runs entirely in local mode — no cluster required:
    spark-submit --master local[*] entity_resolution.py

This mirrors the cross-source entity-matching / dedup work described in the
CV, rebuilt on a distributed-processing stack (PySpark) instead of pandas.
"""
import os
import re
import sys

# Tell Spark's worker processes exactly which Python interpreter to use.
# On Windows, Spark's executors look up `python`/`python3` on PATH
# independently of the current shell/venv, and can hit Windows' built-in
# "App execution alias" stub (which redirects to the Microsoft Store)
# instead of the venv's real interpreter. Setting these explicitly avoids
# relying on PATH resolution inside Spark's subprocesses.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window


def normalize_name(col):
    """Lowercase, strip punctuation, split into first/last-agnostic token set."""
    return F.lower(F.regexp_replace(col, r"[^a-zA-Z\s]", ""))


def normalize_address(col):
    replacements = [
        (r"\bstreet\b", "st"),
        (r"\bavenue\b", "ave"),
        (r"\broad\b", "rd"),
    ]
    normalized = F.lower(F.trim(col))
    for pattern, repl in replacements:
        normalized = F.regexp_replace(normalized, pattern, repl)
    return normalized


def build_match_key(name_col, address_col, city_col):
    """
    Blocking key: sorted first-letters of name tokens + normalized city.
    This is the 'block' used to limit fuzzy comparison to plausible
    candidates only (avoids an O(n*m) full cross join at scale).
    """
    tokens = F.split(F.trim(name_col), r"\s+")
    sorted_initials = F.array_sort(
        F.transform(tokens, lambda t: F.substring(t, 1, 1))
    )
    return F.concat_ws("|", F.concat_ws("", sorted_initials), F.lower(F.trim(city_col)))


def levenshtein_similarity(a, b):
    return 1 - (F.levenshtein(a, b) / F.greatest(F.length(a), F.length(b), F.lit(1)))


def main():
    spark = (
        SparkSession.builder.appName("entity-resolution-local")
        .master("local[*]")
        .getOrCreate()
    )

    # --- Ingest ---
    source_a = spark.read.csv("data/raw/source_a_crm.csv", header=True, inferSchema=True)
    source_b = spark.read.csv("data/raw/source_b_billing.csv", header=True, inferSchema=True)

    # --- Normalize source A (CRM: already has first/last split) ---
    a_norm = source_a.select(
        F.col("customer_ref").alias("source_id"),
        F.lit("crm").alias("source_system"),
        normalize_name(F.concat_ws(" ", F.col("first_name"), F.col("last_name"))).alias("name_norm"),
        normalize_address(F.col("street_address")).alias("address_norm"),
        F.lower(F.trim(F.col("city_name"))).alias("city_norm"),
    )

    # --- Normalize source B (billing: single free-text name field, needs more cleanup) ---
    # Handle "Last, First" pattern by flipping it before normalizing
    flipped = F.when(
        F.col("full_name").contains(","),
        F.concat_ws(
            " ",
            F.trim(F.split(F.col("full_name"), ",").getItem(1)),
            F.trim(F.split(F.col("full_name"), ",").getItem(0)),
        ),
    ).otherwise(F.col("full_name"))

    b_norm = source_b.select(
        F.col("source_customer_id").alias("source_id"),
        F.lit("billing").alias("source_system"),
        normalize_name(flipped).alias("name_norm"),
        normalize_address(F.col("address_line")).alias("address_norm"),
        F.lower(F.trim(F.col("city"))).alias("city_norm"),
    )

    unified = a_norm.unionByName(b_norm)

    # --- Blocking key to limit comparison space ---
    unified = unified.withColumn(
        "block_key", build_match_key(F.col("name_norm"), F.col("address_norm"), F.col("city_norm"))
    )

    # --- Fuzzy match within blocks ---
    left = unified.alias("l")
    right = unified.alias("r")

    candidates = left.join(
        right,
        (F.col("l.block_key") == F.col("r.block_key")) & (F.col("l.source_id") < F.col("r.source_id")),
        "inner",
    )

    scored = candidates.withColumn(
        "name_sim", levenshtein_similarity(F.col("l.name_norm"), F.col("r.name_norm"))
    ).withColumn(
        "addr_sim", levenshtein_similarity(F.col("l.address_norm"), F.col("r.address_norm"))
    ).withColumn(
        "match_score", (F.col("name_sim") * 0.6) + (F.col("addr_sim") * 0.4)
    )

    MATCH_THRESHOLD = 0.82
    matches = scored.filter(F.col("match_score") >= MATCH_THRESHOLD).select(
        F.col("l.source_id").alias("id_a"),
        F.col("r.source_id").alias("id_b"),
        "match_score",
    )

    # --- Assign a common resolved_entity_id via connected components ---
    # The blocking + scoring above is the part that needs to scale (done in Spark).
    # The candidate-pairs graph itself is small by construction (each entity only
    # matches within its block), so connected components is resolved with a plain
    # union-find on the driver rather than iterative Spark joins, which would
    # otherwise build up unbounded query lineage across rounds and stall.
    pair_rows = matches.select("id_a", "id_b").collect()
    all_id_rows = unified.select("source_id").distinct().collect()

    parent = {row["source_id"]: row["source_id"] for row in all_id_rows}

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(x, y):
        rx, ry = find(x), find(y)
        if rx != ry:
            parent[max(rx, ry)] = min(rx, ry)

    for row in pair_rows:
        union(row["id_a"], row["id_b"])

    resolved_map = [(k, find(k)) for k in parent]
    labels = spark.createDataFrame(resolved_map, schema=["source_id", "resolved_entity_id"])

    resolved = unified.join(labels, "source_id")

    # Write output with plain Python instead of Spark's Hadoop-backed CSV writer.
    # spark.write.csv() routes through Hadoop's local-filesystem layer even for a
    # plain local path, which on Windows requires the winutils.exe/hadoop.dll
    # native binaries to be installed separately. For a dataset this size (a
    # few hundred to a few thousand rows), collecting to the driver and writing
    # with Python's csv module is simpler, has zero extra native dependencies,
    # and avoids the whole winutils setup. At real production scale (millions+
    # rows, run on an actual cluster) you'd keep the distributed writer instead.
    import csv
    import os

    rows = resolved.collect()
    output_dir = "data/processed/resolved_entities"
    os.makedirs(output_dir, exist_ok=True)
    output_path = os.path.join(output_dir, "resolved_entities.csv")

    if rows:
        fieldnames = rows[0].asDict().keys()
        with open(output_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            for row in rows:
                writer.writerow(row.asDict())

    n_raw = unified.count()
    n_resolved = resolved.select("resolved_entity_id").distinct().count()
    print(f"Ingested {n_raw} raw records -> resolved to {n_resolved} unique entities.")
    print(f"Wrote output to {output_path}")

    spark.stop()

if __name__ == "__main__":
    main()
