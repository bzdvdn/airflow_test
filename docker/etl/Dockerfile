FROM python:3.12.11-slim AS deps-build

ARG POETRY_VERSION=2.1.3
ARG POETRY_EXPORT_PLUGIN_VERSION=1.8

COPY ./etl ./etl
COPY ./docker/etl/build-dependencies.sh /usr/bin/build-dependencies.sh
COPY pyproject.toml poetry.lock ./
RUN mkdir -p /tmp/dist/wheels

RUN pip install --no-cache-dir poetry==$POETRY_VERSION poetry-plugin-export==$POETRY_EXPORT_PLUGIN_VERSION

RUN poetry export --without-hashes --format=requirements.txt > requirements.txt
RUN /usr/bin/build-dependencies.sh


FROM apache/airflow:2.10.5-python3.12 AS finish
COPY --from=deps-build /tmp/dist/wheels/ /tmp/dist/wheels/
COPY --from=deps-build requirements.txt requirements.txt

USER airflow

RUN pip install -r requirements.txt && \
    pip install --no-cache-dir /tmp/dist/wheels/*.whl

