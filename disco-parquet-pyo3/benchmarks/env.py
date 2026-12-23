"""What a benchmark process needs to know about the fixtures and servers, passed to it as JSON."""

import json
from dataclasses import asdict, dataclass, field
from pathlib import Path


@dataclass
class Env:
    data_dir: str
    """The fixture files (see `data.Layout`); also what the HTTP server serves."""
    work_dir: str
    """Scratch space for local writes."""
    file: str
    dataset: str
    small_files: str
    num_rows: int
    row_group_size: int
    batch_size: int
    busy: bool
    """Whether another Python thread competes for the interpreter all the time."""
    dataset_files: int
    small_file_count: int
    small_file_rows: int
    file_size: int
    """Size in bytes of the single-file fixture, for throughput figures."""
    http: dict[str, str] = field(default_factory=dict)
    """Base URL of the HTTP server, by storage name (`http`, `http+20ms`, ...)."""
    s3: dict[str, str] = field(default_factory=dict)
    """Endpoint of the S3 server, by storage name (`s3`, `s3+20ms`, ...)."""
    bucket: str = "bench"
    s3_access_key: str = "bench"
    s3_secret_key: str = "benchbench"
    s3_region: str = "us-east-1"
    pyfile_delays_ms: dict[str, float] = field(default_factory=dict)
    """Delay per call of a Python file-like, by storage name (`pyfile`, `pyfile+1ms`, ...)."""

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @classmethod
    def from_json(cls, text: str) -> "Env":
        return cls(**json.loads(text))

    @property
    def file_path(self) -> Path:
        return Path(self.data_dir) / self.file

    def s3_options(self, storage: str) -> dict[str, str]:
        """`object_store` configuration of the S3 server behind `storage`."""
        return {
            "aws_endpoint": self.s3[storage],
            "aws_region": self.s3_region,
            "aws_access_key_id": self.s3_access_key,
            "aws_secret_access_key": self.s3_secret_key,
            "aws_allow_http": "true",
            "aws_virtual_hosted_style_request": "false",
        }
