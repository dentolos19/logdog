"""Uploaded files in R2, reached through the Worker's data bridge (`/objects/<key>`), with their `assets` rows."""

import hashlib
import uuid
from urllib.parse import quote

from lib.database import Database, DataError, Row, bridge, data_url

# Tests run against `sqlite:` databases, so objects stay in memory there.
_memory: dict[str, bytes] = {}


class StorageError(DataError):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status


def _request(method: str, key: str, **kwargs):
    response = bridge().request(method, f"objects/{quote(key, safe='/')}", **kwargs)
    if response.status_code == 404 and method in ("GET", "HEAD"):
        return None
    if not response.ok:
        raise StorageError(
            response.status_code,
            f"Storage answered HTTP {response.status_code} for {method}",
        )
    return response


def _local() -> bool:
    return data_url().startswith("sqlite:")


def put_object(key: str, body: bytes, content_type: str) -> None:
    if _local():
        _memory[key] = body
        return
    _request("PUT", key, data=body, headers={"Content-Type": content_type})


def get_object(key: str) -> bytes | None:
    if _local():
        return _memory.get(key)
    response = _request("GET", key)
    return None if response is None else response.content


def delete_object(key: str) -> None:
    if _local():
        _memory.pop(key, None)
        return
    _request("DELETE", key)


def upload_file(
    file_data: bytes, filename: str, content_type: str, db: Database
) -> Row:
    """Store the bytes under the asset ID, then record the asset."""
    asset_id = str(uuid.uuid4())
    file_hash = hashlib.sha256(file_data).hexdigest()
    put_object(asset_id, file_data, content_type)
    try:
        asset = db.execute(
            "INSERT INTO assets (id,name,size,type,hash) VALUES (?,?,?,?,?) RETURNING *",
            (asset_id, filename, len(file_data), content_type, file_hash),
        ).first()
    except DataError:
        delete_object(asset_id)
        raise
    assert asset is not None
    return asset


def download_file(asset_id: str, db: Database) -> bytes | None:
    if db.execute("SELECT 1 FROM assets WHERE id=?", (str(asset_id),)).first() is None:
        return None
    return get_object(str(asset_id))


def delete_file(asset_id: str, db: Database) -> bool:
    """Delete an asset no log file still references, and its object."""
    deleted = db.execute(
        """DELETE FROM assets WHERE id=?
        AND NOT EXISTS (SELECT 1 FROM log_files WHERE asset_id=?) RETURNING id""",
        (str(asset_id), str(asset_id)),
    ).first()
    if deleted is None:
        return False
    delete_object(str(asset_id))
    return True
