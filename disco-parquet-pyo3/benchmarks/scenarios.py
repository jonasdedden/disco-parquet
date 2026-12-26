"""Named sets of arguments for `python -m benchmarks --scenario`: other inputs and environments.

They come before the arguments of the command line, which therefore win, except that `--filter`
narrows what a scenario selects.
"""

# Some take up to minutes per read of a slow source, as they make thousands of small requests: arro3
# streaming remote files (through obstore), arro3 and DuckDB with Python file objects. Those are only
# measured with the shortest delays, in `core`.
NOT_THE_SLOWEST = r"^(?!stream_[^/]*/(s3|http)[^/]*/arro3|[^/]*/pyfile\+[^/]*/(arro3|duckdb))"
LOCAL_AND_S3 = NOT_THE_SLOWEST + r".*/(local|s3|s3\+20ms)/"
LOCAL_AND_FAR = NOT_THE_SLOWEST + r".*/(local|s3\+20ms)/"
READ_A_FILE = r"(read_file|stream_file|read_columns|read_row_group)"
FILE_OBJECTS = f"--filter={NOT_THE_SLOWEST}{READ_A_FILE}/(bytesio|file|pyfile|pyfile\\+20ms)/"
NO_SERVERS = ["--no-http", "--s3=none"]
WIDE = ["--table=wide", "--rows=200000", "--row-group-size=50000"]

DEFAULTS = "disco-parquet,disco-parquet-lowmem,pyarrow,arro3,duckdb"
COMMON = ["--trials=3", "--repeat=3", "--max-seconds=10", f"--libraries={DEFAULTS}"]

# What differs from `COMMON` and the defaults of `python -m benchmarks`: 2 M rows of 8 mixed columns
# in row groups of 131,072 rows, every storage and every CPU.
SCENARIOS: dict[str, list[str]] = {
    "core": [r"--filter=^(?!stream_dataset/s3\+[^/]*/arro3)", f"--libraries={DEFAULTS},pyarrow-lowmem"],
    "wide": [*WIDE, f"--filter={LOCAL_AND_S3}"],
    "text": ["--table=text", "--rows=500000", f"--filter={LOCAL_AND_S3}"],
    "nested": ["--table=nested", "--rows=500000", f"--filter={LOCAL_AND_S3}"],
    "small-row-groups": ["--row-group-size=16384", f"--filter={LOCAL_AND_FAR}"],
    "large-row-groups": ["--row-group-size=1000000", f"--filter={LOCAL_AND_FAR}"],
    "1-cpu": ["--cpus=1", f"--filter={LOCAL_AND_FAR}"],
    "2-cpus": ["--cpus=2", f"--filter={LOCAL_AND_FAR}"],
    "far-away": ["--rtt-ms=100", f"--filter={NOT_THE_SLOWEST}.*/s3\\+100ms/", "--no-http"],
    "slow-files": ["--pyfile-delay-ms=5,20", f"--filter={NOT_THE_SLOWEST}.*/pyfile\\+", *NO_SERVERS],
    "small-row-group-files": ["--row-group-size=16384", "--pyfile-delay-ms=20", FILE_OBJECTS, *NO_SERVERS],
    "wide-files": [*WIDE, "--pyfile-delay-ms=20", FILE_OBJECTS, *NO_SERVERS],
    "8M-rows": [
        "--rows=8000000",
        f"--filter={NOT_THE_SLOWEST}({READ_A_FILE}|write_file)/(local|file|s3\\+20ms)/",
        "--no-http",
    ],
    # Every small read of a file object waits for the other thread, up to 5 ms: minutes for some.
    "busy": [
        "--busy",
        r"--filter=^(read_.*file.*|read_dataset|stream_.*|write_file)/(local/|bytesio/|(file|pyfile)/(disco|pyarrow))",
        *NO_SERVERS,
    ],
}
