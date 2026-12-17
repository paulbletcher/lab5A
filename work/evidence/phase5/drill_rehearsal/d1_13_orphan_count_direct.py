"""Rehearsal only, reads metadata: how many files written at 14:03 UTC are in no snapshot of kloudkart_dev.events."""
import subprocess
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("drill_rehearsal_orphan_count").getOrCreate()
known = {r[0].replace("file:", "") for r in spark.sql(
    "SELECT file_path FROM lake.kloudkart_dev.events.all_files").collect()}
new = subprocess.run(["find", "/home/jovyan/lake/warehouse/kloudkart_dev/events/data", "-type", "f",
                      "-newermt", "2026-12-17 14:03:00", "!", "-newermt", "2026-12-17 14:04:00"],
                     capture_output=True, text=True).stdout.split()
orphans = [f for f in new if f not in known]
print(f"REHEARSAL: files written 14:03 UTC: {len(new)}; in no snapshot (orphans): {len(orphans)}; "
      f"total size {sum(__import__('os').path.getsize(f) for f in orphans) / 2**20:.1f} MiB")
print("  e.g.", orphans[0] if orphans else "-")
spark.stop()
