#!/usr/bin/env bash
# Called by the `semver` and `openapi-breaking` CI jobs after their check found
# a breaking change (#2205). Passes only if the pull request carries the
# `breaking-change` label, which is how an intended break is acknowledged.
#
# The label is read now, through the API, rather than from the event payload:
# a label added after the run started is then honoured by a re-run.
#
# usage: ci_breaking_change_ack.sh "<what broke>"   (env: PR, GH_TOKEN, GITHUB_REPOSITORY)
set -euo pipefail

what="${1:?usage: ci_breaking_change_ack.sh <what broke>}"
label="breaking-change"

if [ -z "${PR:-}" ]; then
  # A push: the change is already merged, so the pull request was the place
  # to acknowledge it. Fail so the break is seen.
  echo "::error::a breaking change to $what reached ${GITHUB_REF_NAME:-this branch} (see the step above)"
  exit 1
fi

labels=$(gh api "repos/$GITHUB_REPOSITORY/issues/$PR/labels" --jq '.[].name')
if printf '%s\n' "$labels" | grep -qx "$label"; then
  echo "::warning::breaking change to $what, acknowledged by the '$label' label"
  exit 0
fi

echo "::error::this pull request breaks $what (see the step above). If the break is intended, add the '$label' label and re-run this job; docs/VERSIONING.md says which release it belongs in."
exit 1
