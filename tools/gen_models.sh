#!/bin/sh
# Generates the shared DTO models of both course parts from the one contract openapi.yaml.
# Run from the project root after every change of components/schemas:  sh tools/gen_models.sh
set -eu
cd "$(dirname "$0")/../backend"
uv run --quiet datamodel-codegen \
  --input ../openapi.yaml --input-file-type openapi \
  --output app/models/generated.py \
  --output-model-type pydantic_v2.BaseModel \
  --target-python-version 3.14 \
  --use-standard-collections --use-union-operator --use-schema-description --field-constraints \
  --strict-types int bool --enum-field-as-literal all --disable-timestamp \
  --custom-file-header '"""Generated from openapi.yaml by tools/gen_models.sh - do not edit by hand."""'
echo "backend/app/models/generated.py updated"
