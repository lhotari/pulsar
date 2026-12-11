#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# The triage run of .github/workflows/triage.yaml. Reads its inputs from the environment:
#   APPLY (true|false), ONLY_PR, ONLY_ISSUE, LIMIT, USE_LLM (true|false), LLMAO_KEY
# An input that is not what it should be fails the run: a mistyped pull request number must never widen an
# apply run from one item to the whole queue.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

fail() { echo "::error::$1" >&2; exit 2; }
number() { [[ "$2" =~ ^[1-9][0-9]{0,8}$ ]] || fail "$1 must be a number, got '$2'"; }

args=(run)
number "limit" "${LIMIT:-10}"
args+=(--limit "${LIMIT:-10}")
if [[ -n "${ONLY_PR:-}" ]]; then number "pr" "$ONLY_PR"; args+=(--pr "$ONLY_PR"); fi
if [[ -n "${ONLY_ISSUE:-}" ]]; then number "issue" "$ONLY_ISSUE"; args+=(--issue "$ONLY_ISSUE"); fi
case "${APPLY:-false}" in
  true) args+=(--apply) ;;
  false | "") ;;
  *) fail "apply must be true or false" ;;
esac

if [[ "${USE_LLM:-true}" == "true" && -n "${LLMAO_KEY:-}" ]]; then
  # The judge needs the Claude Agent SDK, which uv installs from the script's pinned requirement.
  command -v uv > /dev/null || pipx install uv
  exec "$here/triage.py" "${args[@]}"
fi
# Hard signals only: the standard library is enough, so nothing is installed.
exec python3 "$here/triage.py" "${args[@]}" --no-llm
