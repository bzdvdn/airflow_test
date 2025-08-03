#!/bin/bash
set -e

cat /opt/clickhouse/tables/requests__file_share.sql | clickhouse-client