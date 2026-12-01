# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

import Config

if config_env() == :test do
  import_config "test.exs"
end
