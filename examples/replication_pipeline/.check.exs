# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

[
  parallel: false,
  retry: false,
  tools: [
    # Qualification audits this lockfile and runs Dialyzer separately.
    {:unused_deps, false},
    {:hex_audit, false},
    {:dialyzer, false},
    {:credo, command: "mix credo --strict"},
    {:sobelow, command: "mix sobelow --exit medium --no-router --skip"}
  ]
]
