# Local GTFS-RT collection-cadence experiment

`gtfs_rt_cadence_test.py` is an explicitly invoked experiment, not an offline unit test or scheduled collector. It can fetch the external feed and write local output. Review its settings and environment before running it; do not include it in test discovery. The captured CSV is retained as historical evidence, not as a maintained dataset.
