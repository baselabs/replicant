# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

[package_dir] = System.argv()
{:ok, metadata} = :file.consult(Path.join(package_dir, "hex_metadata.config"))
meta = Map.new(metadata)

requirements =
  Map.new(meta["requirements"], fn requirement ->
    requirement |> Map.new() |> Map.pop!("name")
  end)

files =
  Enum.filter(meta["files"], fn path ->
    case File.lstat!(path).type do
      :regular -> true
      :directory -> false
      _ -> raise "Hex package source contains a linked or nonregular file"
    end
  end)

expected = %{
  "directory" => ".",
  "app" => meta["app"],
  "files" => Enum.sort(files),
  "requirements" => requirements
}

json = File.read!(".github/hex-packages.json")

{declaration, :ok, ""} =
  JSON.decode(json, :ok,
    object_start: fn _ -> %{} end,
    object_push: fn key, value, object ->
      if Map.has_key?(object, key), do: raise("Duplicate key in the Hex package declaration")
      Map.put(object, key, value)
    end,
    object_finish: fn object, acc -> {object, acc} end
  )

package_name = ~r/\A(?:baselabs\/)?[a-z][a-z0-9_]*\z/

with true <- meta["name"] == "replicant",
     %{"replicant" => %{"files" => declared_files} = entry} <- declaration,
     true <- map_size(declaration) == 1 and is_list(declared_files),
     {aliases, entry} <- Map.pop(entry, "aliases", []),
     true <- is_list(aliases) and aliases == Enum.uniq(aliases),
     true <- Enum.all?(aliases, &(is_binary(&1) and &1 =~ package_name)),
     true <- Map.put(entry, "files", Enum.sort(declared_files)) == expected do
  :ok
else
  _ ->
    raise ".github/hex-packages.json differs from the Hex name, app, files, or requirements"
end
