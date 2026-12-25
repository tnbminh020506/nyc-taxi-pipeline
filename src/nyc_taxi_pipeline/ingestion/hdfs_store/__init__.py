# Guide ingestion 02: HDFS, Parquet và manifest.
"""Streaming WebHDFS I/O and immutable, verified dataset publication.

HDFS is the handoff authority. Local files are staging/cache only. A new immutable
manifest is published last; no delete-then-rename of a shared 'latest' manifest.
"""

import hashlib
import json
import logging
import os
import posixpath
import re
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import quote, unquote, urlsplit, urlunsplit

import requests

from ..common import file_sha256, json_bytes

LOG = logging.getLogger(__name__)


def publish_json(store, uri, payload):
    with TemporaryDirectory(prefix="taxi-hdfs-") as directory:
        path = Path(directory) / "document.json"
        path.write_bytes(json_bytes(payload) + b"\n")
        return store.put(path, uri)


class _HashedReader:
    def __init__(self, response, length, *, label=None):
        self.raw = response.raw
        self.length = length
        self.digest = hashlib.sha256()
        self.bytes_read = 0
        self.label = label
        self._next_log = time.monotonic() + 15

    def __len__(self):
        return self.length

    def tell(self):
        return self.bytes_read

    def read(self, size=-1):
        data = self.raw.read(size)
        self.digest.update(data)
        self.bytes_read += len(data)
        if self.label and time.monotonic() >= self._next_log:
            pct = (self.bytes_read * 100.0 / self.length) if self.length else 0.0
            LOG.info("Streaming %s to HDFS: %.1f/%.1f MiB (%.0f%%)",
                     self.label, self.bytes_read / (1024 * 1024), self.length / (1024 * 1024), pct)
            self._next_log = time.monotonic() + 15
        return data


class WebHDFS:
    def __init__(self, config):
        self.config = config
        self.settings = config["storage"]
        self.base = self.settings["webhdfs_url"].rstrip("/")
        self.fs_uri = self.settings["fs_uri"].rstrip("/")
        self.authority = urlsplit(self.fs_uri).netloc
        self.replication = self.settings.get("replication", 2)
        self.session = requests.Session()

    def close(self):
        self.session.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def path(self, value):
        parsed = urlsplit(str(value))
        if parsed.scheme and (parsed.scheme != "hdfs" or parsed.netloc != self.authority):
            raise ValueError("HDFS URI must use the configured filesystem authority")
        path = unquote(parsed.path)
        if (not path.startswith("/") or ".." in path.split("/") or "\x00" in path
                or parsed.query or parsed.fragment):
            raise ValueError("HDFS path must be absolute and contain no traversal/query/fragment")
        return posixpath.normpath(path)

    def uri(self, path):
        return self.fs_uri + self.path(path)

    def request(self, method, path, op, **params):
        response = self.session.request(
            method, self.base + "/webhdfs/v1" + quote(self.path(path), safe="/"),
            params={"op": op, "user.name": self.settings.get("user", "hadoop"), **params},
            timeout=(10, self.settings.get("timeout_seconds", 60)), allow_redirects=False)
        response.raise_for_status()
        return response

    def data_url(self, response):
        if response.status_code != 307 or "Location" not in response.headers:
            raise ValueError("WebHDFS expected an explicit NameNode -> DataNode redirect")
        parsed = urlsplit(response.headers["Location"])
        mapping = self.settings.get("data_node_map", {})
        mapped = mapping.get(parsed.netloc)
        if mapped is None:
            # Some NameNodes advertise a Docker IP instead of the configured
            # hostname. Distinct published DataNode ports permit an exact map.
            matches = [value for key, value in mapping.items() if urlsplit("http://" + key).port == parsed.port]
            mapped = matches[0] if len(matches) == 1 else None
        if mapped is not None:
            target = urlsplit(mapped)
            return urlunsplit((target.scheme, target.netloc, parsed.path, parsed.query, ""))
        if parsed.scheme not in ("http", "https"):
            raise ValueError("Invalid DataNode redirect scheme")
        return response.headers["Location"]

    @contextmanager
    def open(self, uri):
        with self.request("GET", uri, "OPEN") as redirect:
            url = self.data_url(redirect)
        with self.session.get(url, stream=True, timeout=(10, self.settings.get("timeout_seconds", 60))) as response:
            response.raise_for_status()
            yield response

    def status(self, uri):
        with self.request("GET", uri, "GETFILESTATUS") as response:
            return response.json()["FileStatus"]

    def blocks(self, uri):
        with self.request("GET", uri, "GETFILEBLOCKLOCATIONS", offset=0, length=self.status(uri)["length"]) as response:
            return response.json()["BlockLocations"]["BlockLocation"]

    def wait_replicas(self, uri):
        started = time.monotonic()
        deadline = started + self.settings.get("replication_wait_seconds", 60)
        next_log = started + 10
        while True:
            status, blocks = self.status(uri), self.blocks(uri)
            if (status["replication"] >= self.replication
                    and (not status["length"] or blocks)
                    and all(not block.get("corrupt") and len(set(block["names"])) >= self.replication for block in blocks)):
                return blocks
            now = time.monotonic()
            if now >= deadline:
                raise ValueError(f"HDFS file is not replicated to {self.replication} DataNodes: {uri}")
            if now >= next_log:
                LOG.info("Waiting for %d HDFS replicas of %s (%.0fs elapsed)",
                         self.replication, self.path(uri), now - started)
                next_log = now + 15
            time.sleep(1)

    def sha256(self, uri):
        digest = hashlib.sha256()
        with self.open(uri) as response:
            for chunk in response.iter_content(1024 * 1024):
                digest.update(chunk)
        return digest.hexdigest()

    def put(self, local, uri):
        local = Path(local)
        checksum = file_sha256(local)
        try:
            exists = self.status(uri)
        except requests.HTTPError as error:
            if error.response.status_code != 404:
                raise
            exists = None
        if exists is None:
            temporary = self.path(uri) + ".upload-" + uuid.uuid4().hex
            try:
                with local.open("rb") as handle:
                    self._upload(handle, temporary, local.stat().st_size)
                self._commit_upload(temporary, uri, local.stat().st_size, checksum)
            finally:
                self._discard_upload(temporary)
        else:
            self._verify_existing(local.stat().st_size, uri, checksum, exists)
        return {"uri": self.uri(uri), "sha256": checksum, "bytes": local.stat().st_size,
                "replication": self.replication}

    def _verify_existing(self, length, uri, checksum, status):
        if status["length"] != length or self.sha256(uri) != checksum:
            raise ValueError("Existing immutable HDFS file differs; refusing overwrite")
        self.wait_replicas(uri)

    def _upload(self, handle, temporary, length):
        parent = posixpath.dirname(self.path(temporary))
        with self.request("PUT", parent, "MKDIRS") as response:
            if not response.json()["boolean"]:
                raise ValueError("HDFS mkdir failed")
        with self.request("PUT", temporary, "CREATE", overwrite="false", replication=self.replication,
                          blocksize=self.settings.get("block_size", 64 * 1024 * 1024)) as redirect:
            url = self.data_url(redirect)
        with self.session.put(url, data=handle, headers={"Content-Type": "application/octet-stream",
                                                       "Content-Length": str(length)},
                              timeout=(10, self.settings.get("timeout_seconds", 60)),
                              allow_redirects=False) as response:
            response.raise_for_status()
            if response.status_code != 201:
                raise ValueError("DataNode did not finish CREATE")

    def _commit_upload(self, temporary, uri, length, checksum):
        if self.status(temporary)["length"] != length or self.sha256(temporary) != checksum:
            raise ValueError("HDFS upload length/SHA-256 mismatch")
        self.wait_replicas(temporary)
        with self.request("PUT", temporary, "RENAME", destination=self.path(uri)) as response:
            renamed = response.json()["boolean"]
        if not renamed:
            # Concurrent workers can publish the same content-addressed object.
            self._verify_existing(length, uri, checksum, self.status(uri))

    def _discard_upload(self, temporary):
        try:
            with self.request("DELETE", temporary, "DELETE", recursive="false"):
                pass
        except requests.RequestException:
            pass

    def import_http(self, source, directory, filename):
        """Stream an original HTTP object into HDFS before any local processing."""
        if (urlsplit(source).scheme != "https" or not filename or filename in (".", "..")
                or "/" in filename or "\\" in filename):
            raise ValueError("HTTP import needs an HTTPS URL and a plain filename")
        temporary = self.path(directory) + "/.source-upload-" + uuid.uuid4().hex
        try:
            with requests.Session() as source_session:
                with source_session.get(source, stream=True, headers={"Accept-Encoding": "identity"},
                                        timeout=(10, self.settings.get("timeout_seconds", 60))) as response:
                    response.raise_for_status()
                    length = int(response.headers.get("Content-Length", "0"))
                    if length <= 0 or response.headers.get("Content-Encoding", "identity") != "identity":
                        raise ValueError("Original source must provide an uncompressed Content-Length")
                    LOG.info("Importing %s (%.1f MiB) into HDFS...", filename, length / (1024 * 1024))
                    reader = _HashedReader(response, length, label=filename)
                    self._upload(reader, temporary, length)
                    if reader.bytes_read != length:
                        raise ValueError("Original source body is incomplete")
                    checksum = reader.digest.hexdigest()
                    source_metadata = {key: response.headers[key] for key in ("ETag", "Last-Modified")
                                       if key in response.headers}
            uri = self.path(directory) + f"/{checksum}-{filename}"
            self._commit_upload(temporary, uri, length, checksum)
            LOG.info("Imported %s into HDFS", filename)
            return {"uri": self.uri(uri), "sha256": checksum, "bytes": length,
                    "replication": self.replication, "source_url": source, **source_metadata}
        finally:
            self._discard_upload(temporary)

    def download(self, uri, target, checksum):
        self.path(uri)  # Validate authority/path even when a verified cache exists.
        if not isinstance(checksum, str) or not re.fullmatch(r"[0-9a-f]{64}", checksum):
            raise ValueError("Expected a SHA-256 hex digest for HDFS download")
        target = Path(target)
        if target.is_file() and file_sha256(target) == checksum:
            return target
        target.parent.mkdir(parents=True, exist_ok=True)
        partial = target.with_name(target.name + "." + uuid.uuid4().hex + ".tmp")
        try:
            with partial.open("wb") as handle, self.open(uri) as response:
                total = int(response.headers.get("Content-Length", "0") or 0)
                if total >= 5 * 1024 * 1024:
                    LOG.info("Downloading %s (%.1f MiB) from HDFS...",
                             posixpath.basename(self.path(uri)), total / (1024 * 1024))
                written = 0
                next_log = time.monotonic() + 15
                for chunk in response.iter_content(1024 * 1024):
                    handle.write(chunk)
                    written += len(chunk)
                    if total >= 5 * 1024 * 1024 and time.monotonic() >= next_log:
                        LOG.info("Downloading %s: %.1f/%.1f MiB (%.0f%%)",
                                 posixpath.basename(self.path(uri)),
                                 written / (1024 * 1024), total / (1024 * 1024), written * 100.0 / total)
                        next_log = time.monotonic() + 15
            if file_sha256(partial) != checksum:
                raise ValueError("HDFS download SHA-256 differs from manifest")
            os.replace(partial, target)
        finally:
            partial.unlink(missing_ok=True)
        return target

    def json(self, uri, *, max_bytes: int = 128 * 1024 * 1024):
        content = bytearray()
        with self.open(uri) as response:
            for chunk in response.iter_content(65536):
                content.extend(chunk)
                if max_bytes and len(content) > max_bytes:
                    raise ValueError(f"HDFS JSON exceeds {max_bytes // (1024 * 1024)} MiB")
        return json.loads(content)
