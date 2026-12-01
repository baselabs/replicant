# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.Change do
  @moduledoc """
  Represents a change delivered to a sink as part of a `Replicant.Transaction`
  or a snapshot batch.

  ## Unchanged TOAST
  An UPDATE can omit a TOASTed value that it leaves unchanged. Replicant lists
  that column in `unchanged` and omits it from `record`. Leave that column's
  stored value intact when applying the change.

  ## Replica identity
  Under the default identity, a DELETE and an UPDATE's `old_record` carry only
  key columns. `old_record` is key-only unless the table is `REPLICA IDENTITY
  FULL`.

  ## String keys
  Column names in `record` and `old_record` are strings.
  """

  @type op :: :insert | :update | :delete | :truncate | :snapshot

  @type t :: %__MODULE__{
          op: op() | nil,
          schema: String.t() | nil,
          table: String.t() | nil,
          record: %{String.t() => term()} | nil,
          old_record: %{String.t() => term()} | nil,
          unchanged: [String.t()],
          columns: [Replicant.Change.Column.t()],
          commit_lsn: Replicant.lsn() | nil,
          ordinal: non_neg_integer()
        }

  defstruct [
    :op,
    :schema,
    :table,
    :record,
    :old_record,
    unchanged: [],
    columns: [],
    commit_lsn: nil,
    ordinal: 0
  ]

  defmodule Column do
    @moduledoc """
    Describes a delivered column using the source's relation metadata.
    `type_modifier` is a signed 32-bit integer. PostgreSQL uses `-1`
    when the column has no type modifier.
    """

    @type t :: %__MODULE__{
            name: String.t() | nil,
            type: String.t() | nil,
            flags: [atom()],
            type_modifier: integer() | nil
          }

    defstruct [:name, :type, :type_modifier, flags: []]
  end
end
