from pydantic_settings import BaseSettings, SettingsConfigDict


class LakeSettings(BaseSettings):
    """Read from `LAKE_*` environment variables.

    `catalog` is the DuckLake metadata store, e.g. `sqlite:/abs/path/catalog.sqlite` locally
    or `postgres:dbname=... host=...` deployed. `data_path` is where Parquet files are
    written, e.g. `/abs/path/lake/` or `s3://bucket/lake/`.
    """

    model_config = SettingsConfigDict(env_prefix="LAKE_", frozen=True)

    catalog: str
    data_path: str
