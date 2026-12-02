"""Upload the raw files and the manifest to a Unity Catalog volume, incrementally.

Ingest runs outside Databricks; the job on Databricks reads the files from a volume.
The volume keeps the same layout as ``data/raw/`` (``manifest.csv`` plus the paths in
it), so the transforms read it the same way.

Incremental: the volume's own ``manifest.csv`` says what is already there. A file is
uploaded only if the volume's manifest has no row with the same path and SHA-256, so a
re-run uploads nothing. The manifest is uploaded last, after every file it lists: if an
upload fails part-way, the volume's manifest still describes only files that are there,
and the next run uploads the rest. Before uploading, each local file is checked against
its local manifest row.

Credentials come from the environment, never from the repo: ``DATABRICKS_HOST`` and
``DATABRICKS_TOKEN``, or a profile in ``~/.databrickscfg`` (``DATABRICKS_CONFIG_PROFILE``),
as for the Databricks CLI.

    python -m fmi_lakehouse.ingest.upload --raw data/raw \\
        --volume /Volumes/workspace/fmi_weather/raw --create
"""

from __future__ import annotations

import argparse
import io
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO, Protocol

from fmi_lakehouse.ingest import manifest

if TYPE_CHECKING:
    from databricks.sdk import WorkspaceClient

DEFAULT_VOLUME = "/Volumes/workspace/fmi_weather/raw"


class Files(Protocol):
    """The part of the SDK's Files API used here (``WorkspaceClient().files``)."""

    def upload(
        self, file_path: str, contents: BinaryIO, *, overwrite: bool | None = None
    ) -> None: ...

    def download(self, file_path: str):  # noqa: ANN201  (DownloadResponse, with .contents)
        ...


@dataclass(frozen=True)
class Volume:
    catalog: str
    schema: str
    name: str

    @classmethod
    def parse(cls, path: str) -> Volume:
        parts = path.strip("/").split("/")
        if len(parts) != 4 or parts[0] != "Volumes":
            raise ValueError(f"not a volume path (/Volumes/<catalog>/<schema>/<volume>): {path}")
        return cls(*parts[1:])

    @property
    def path(self) -> str:
        return f"/Volumes/{self.catalog}/{self.schema}/{self.name}"

    @property
    def full_name(self) -> str:
        return f"{self.catalog}.{self.schema}.{self.name}"


def remote_manifest(files: Files, volume: Volume) -> bytes | None:
    """The volume's manifest.csv, or None if there is none yet."""
    from databricks.sdk.errors import NotFound

    try:
        response = files.download(f"{volume.path}/{manifest.MANIFEST_NAME}")
    except NotFound:
        return None
    with response.contents as stream:
        return stream.read()


def pending(raw: Path, remote: bytes | None) -> list[manifest.ManifestRow]:
    """Local manifest rows whose file isn't in the volume with the same checksum."""
    there = set()
    if remote is not None:
        there = {(r.path, r.sha256) for r in manifest.parse(remote.decode("utf-8"))}
    rows = manifest.read(raw / manifest.MANIFEST_NAME)
    return [r for r in rows if (r.path, r.sha256) not in there]


def upload(raw: Path, files: Files, volume: Volume, *, dry_run: bool = False) -> list[str]:
    """Upload what's missing or changed, then the manifest; returns the uploaded paths."""
    local_manifest = raw / manifest.MANIFEST_NAME
    if not local_manifest.exists():
        raise FileNotFoundError(f"no manifest at {local_manifest}")
    remote = remote_manifest(files, volume)
    todo = pending(raw, remote)
    for row in todo:
        if manifest.sha256_of(raw / row.path) != row.sha256:
            raise ValueError(f"{row.path}: checksum doesn't match the local manifest")
    local = local_manifest.read_bytes()
    uploaded = [row.path for row in todo]
    if local != remote:
        uploaded.append(manifest.MANIFEST_NAME)
    if dry_run:
        return uploaded
    for row in todo:
        with (raw / row.path).open("rb") as fh:
            files.upload(f"{volume.path}/{row.path}", fh, overwrite=True)
    if local != remote:
        files.upload(f"{volume.path}/{manifest.MANIFEST_NAME}", io.BytesIO(local), overwrite=True)
    return uploaded


def ensure_volume(client: WorkspaceClient, volume: Volume) -> None:
    """Create the schema and the managed volume if they don't exist."""
    from databricks.sdk.errors import NotFound
    from databricks.sdk.service.catalog import VolumeType

    try:
        client.volumes.read(volume.full_name)
        return
    except NotFound:
        pass
    try:
        client.schemas.get(f"{volume.catalog}.{volume.schema}")
    except NotFound:
        client.schemas.create(name=volume.schema, catalog_name=volume.catalog)
    client.volumes.create(
        catalog_name=volume.catalog,
        schema_name=volume.schema,
        name=volume.name,
        volume_type=VolumeType.MANAGED,
    )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--raw", type=Path, default=Path("data/raw"))
    parser.add_argument(
        "--volume", default=DEFAULT_VOLUME, help="/Volumes/<catalog>/<schema>/<volume>"
    )
    parser.add_argument(
        "--create", action="store_true", help="create the schema and volume if missing"
    )
    parser.add_argument("--dry-run", action="store_true", help="list what would be uploaded")
    args = parser.parse_args(argv)

    from databricks.sdk import WorkspaceClient

    volume = Volume.parse(args.volume)
    client = WorkspaceClient()
    if args.create:
        ensure_volume(client, volume)
    uploaded = upload(args.raw, client.files, volume, dry_run=args.dry_run)
    verb = "would upload" if args.dry_run else "uploaded"
    print(f"{verb} {len(uploaded)} files to {volume.path}")
    for path in uploaded:
        print(f"  {path}")


if __name__ == "__main__":
    main()
