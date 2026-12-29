"""Compare incremental receipt decoding with full Archive reads in local Spark."""

from tempfile import TemporaryDirectory

from nyc_taxi_pipeline.pipeline.batch import archive_input as archive
from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as demo
from nyc_taxi_pipeline.pipeline.spark_session import build_spark


def main():
    spark = build_spark("batch-archive-cache", master="local[2]", log_level="ERROR",
                        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"})
    cache = archive.ArchiveFileCache(incremental=True)
    try:
        with TemporaryDirectory() as root:
            source = demo.SampleArchive(root)
            source.events([demo.ride("a", demo.local("08:01")),
                           demo.pickup("trip", ["a"], demo.local("08:05"))])
            source.accept_all()
            earlier = archive.load_snapshot(spark, source.snapshot(cutoff="08:15", snapshot_id="first"))
            source.events([demo.dropoff("trip", "a", demo.local("08:20"))], start=2)
            source.accept_all()
            later = archive.load_snapshot(spark, source.snapshot(cutoff="08:30", snapshot_id="second"))

            for snapshot, new_files in ((earlier, 1), (later, 1), (earlier, 0)):
                full = archive.read_archive(spark, snapshot)
                try:
                    incremental = archive.read_archive(spark, cache.localize(spark, snapshot), cache=cache)
                    try:
                        for name in ("requests", "pickups", "dropoffs"):
                            assert getattr(incremental, name).collect() == getattr(full, name).collect(), name
                        assert incremental.quality["event_files_decoded"] == new_files
                        assert incremental.quality["admission_files_decoded"] == new_files
                        assert all(incremental.quality[key] == value for key, value in full.quality.items())
                    finally:
                        incremental.release()
                finally:
                    full.release()
    finally:
        try:
            cache.close()
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
