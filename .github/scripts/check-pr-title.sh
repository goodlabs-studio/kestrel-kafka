#!/usr/bin/env bash
# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

# A pull request title must be a Conventional Commit subject: it becomes the squash-merge subject that Release Please reads
# (docs/RELEASING.md). Usage: check-pr-title.sh "<title>"
set -uo pipefail
title="${1-}"
pattern='^(feat|fix|perf|revert|docs|test|refactor|build|ci|chore)(\([a-z0-9._/-]+\))?!?: [^[:space:]].*$'
if [[ "$title" =~ $pattern ]]; then
  echo "ok: $title"
else
  echo "::error::PR title '$title' is not a Conventional Commit subject: <type>[(scope)][!]: <description>, with type one of feat, fix, perf, revert, docs, test, refactor, build, ci, chore"
  exit 1
fi
