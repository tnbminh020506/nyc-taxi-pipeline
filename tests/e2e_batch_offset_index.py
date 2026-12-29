"""Exercise real Spark processing across index restart and reordered cutoffs."""
from pathlib import Path
from tempfile import TemporaryDirectory

from nyc_taxi_pipeline.pipeline.batch import archive_input as archive, demo_snapshot as demo, window_summary
from nyc_taxi_pipeline.pipeline.batch.offset_index import OffsetIndex
from nyc_taxi_pipeline.pipeline.spark_session import build_spark


def main():
    spark = build_spark("batch-offset-index", master="local[1]", log_level="ERROR",
                        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false",
                              "spark.python.worker.reuse": "false"})
    cache = archive.ArchiveFileCache()
    try:
        with TemporaryDirectory() as root:
            source = demo.SampleArchive(root)
            source.events([demo.ride("a", demo.local("08:01")),
                           demo.pickup("trip", ["a"], demo.local("08:05"))])
            source.accept_all()
            first = archive.load_snapshot(spark, source.snapshot(cutoff="08:15", snapshot_id="first"))
            source.events([demo.dropoff("trip", "a", demo.local("08:20"))], start=2)
            source.accept_all()
            second = archive.load_snapshot(spark, source.snapshot(cutoff="08:30", snapshot_id="second"))
            for snapshot, expected, dropoffs in ((first, 2, 0), (second, 1, 1), (first, 0, 0)):
                index = OffsetIndex(Path(root, "index"), cache)
                filtered = index.read(spark, snapshot, snapshot.cutoff)
                assert filtered.quality["offsets_new"] == expected
                assert filtered.dropoffs.count() == dropoffs
                full = archive.read_archive(spark, snapshot)
                config = window_summary.WindowCountConfig(
                    snapshot.scope_id, snapshot.input_snapshot_id, snapshot.cutoff, demo.at("08:00"), only_latest=True,
                )
                try:
                    actual = window_summary.compute_window_counts(filtered, config, zones=(161, 230))
                    reference = window_summary.compute_window_counts(full, config, zones=(161, 230))
                    try:
                        assert actual.global_counts == reference.global_counts
                        assert window_summary.staging_rows(actual) == window_summary.staging_rows(reference)
                    finally:
                        actual.release()
                        reference.release()
                finally:
                    full.release()
                    filtered.release()
    finally:
        try:
            cache.close()
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
