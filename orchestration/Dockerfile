# Airflow image with the datalab tools (datagen, loader, dbt) in their own virtualenv.
# Airflow pins its own dependencies (pyarrow 25, pydantic...): ours (pyarrow 27...) live in
# /opt/datalab-venv and are only reached through their command lines. Build context: repo root.
FROM apache/airflow:3.4.1-python3.13@sha256:027275fd9c9e4a646b4a91e1b2a0cf4cf3bf04b3c6a7f22e7894f1d04ede55f7

COPY --from=astral/uv:0.14.0@sha256:63f073253f2826c7776cfd6072c08003422c4ada0ed87c7edc734ad2358f2c7f /uv /usr/local/bin/uv

USER root
RUN mkdir -p /opt/datalab /opt/datalab-venv && chown airflow:0 /opt/datalab /opt/datalab-venv
USER airflow

# The image's Python (3.13, as .python-version), a venv outside the source tree: at run time
# the repository is mounted on /opt/datalab, and the editable installs then use the live code.
ENV UV_PROJECT_ENVIRONMENT=/opt/datalab-venv \
    UV_PYTHON_DOWNLOADS=never \
    UV_LINK_MODE=copy \
    UV_COMPILE_BYTECODE=1 \
    UV_NO_CACHE=1
WORKDIR /opt/datalab

# Dependencies first (cached layer), then the workspace packages. Group `dbt` only: no dev tools.
COPY --chown=airflow:0 pyproject.toml uv.lock .python-version ./
COPY --chown=airflow:0 loader/pyproject.toml loader/
COPY --chown=airflow:0 source_db/datagen/pyproject.toml source_db/datagen/
RUN uv sync --frozen --no-default-groups --group dbt --no-install-workspace
COPY --chown=airflow:0 loader loader
COPY --chown=airflow:0 source_db/datagen source_db/datagen
RUN uv sync --frozen --no-default-groups --group dbt

WORKDIR /opt/airflow
