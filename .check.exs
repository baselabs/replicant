# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

[
  # CI disables the Mix build lock for these serial checks.
  parallel: false,
  retry: false,
  tools: [
    # Qualification runs mix audit before the build and Dialyzer after this check.
    {:unused_deps, false},
    {:hex_audit, false},
    {:mix_audit, false},
    {:dialyzer, false},
    {:credo, command: "mix credo --strict"},
    {:sobelow, command: "mix sobelow --exit medium --no-router --skip"},
    # Docs build in :dev, as release qualification does.
    {:ex_doc, command: "mix docs --warnings-as-errors", env: %{"MIX_ENV" => "dev"}},
    {:reuse,
     command: [
       "pipx",
       "run",
       "--spec",
       "reuse[charset-normalizer]==6.3.0",
       "reuse",
       "lint",
       "-q"
     ]}
  ]
]
