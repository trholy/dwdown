import json
import logging
import os


def load_manifest(path: str | None, logger: logging.Logger | None = None) -> dict:
    """
    Loads a variable mapping manifest JSON file.

    :param path: Path to the manifest file, or None if not located.
    :param logger: Optional logger to warn on a read/parse failure.
    :return: The manifest dict with a guaranteed 'variables' key, or an
     empty skeleton if the path is None, missing, or unreadable.
    """
    if not path or not os.path.exists(path):
        return {"variables": {}}
    try:
        with open(path, "r", encoding="utf-8") as f:
            manifest = json.load(f)
        manifest.setdefault("variables", {})
        return manifest
    except (OSError, json.JSONDecodeError) as e:
        if logger is not None:
            logger.warning(f"Could not read variable mapping manifest at {path}: {e}")
        return {"variables": {}}


def save_manifest(path: str, manifest: dict) -> None:
    """
    Writes a variable mapping manifest dict to disk as JSON.

    :param path: Path to write the manifest to.
    :param manifest: The manifest dict to persist.
    """
    with open(path, "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2, sort_keys=True)
