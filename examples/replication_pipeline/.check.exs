# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

[
  parallel: false,
  retry: false,
  tools: [
    # The CI edit gate audits this lockfile and CI runs Dialyzer after compilation.
    {:unused_deps, false},
    {:hex_audit, false},
    {:dialyzer, false},
    {:credo, command: "mix credo --strict"},
    {:sobelow, command: "mix sobelow --exit medium --no-router --skip"}
  ]
]
