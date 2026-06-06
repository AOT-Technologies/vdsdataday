"""Auto Loader configuration helpers for the orders medallion pipeline.

Pure functions only: they build option dicts and paths, they do not read or write.
The actual readStream/writeStream calls live in the notebook entry points.
"""


def checkpoint_path(catalog: str, table: str) -> str:
    """Checkpoint location for a streaming ingest, inside the UC checkpoints volume (never DBFS)."""
    return f"/Volumes/{catalog}/bronze/checkpoints/{table}"


def schema_location(catalog: str, table: str) -> str:
    """Auto Loader schema tracking location, co-located with the stream's checkpoint."""
    return f"{checkpoint_path(catalog, table)}/_schema"


def cloudfiles_options(schema_location: str) -> dict[str, str]:
    """Options for an Auto Loader (cloudFiles) read of the landing container.

    - multiLine=true because the source files are pretty-printed JSON *arrays*, not JSON Lines.
    - schemaEvolutionMode=addNewColumns: a new source column intentionally fails the stream once
      and succeeds on retry (the job task has max_retries for this).
    """
    return {
        "cloudFiles.format": "json",
        "cloudFiles.schemaLocation": schema_location,
        "cloudFiles.schemaEvolutionMode": "addNewColumns",
        "cloudFiles.inferColumnTypes": "true",
        "multiLine": "true",
    }
