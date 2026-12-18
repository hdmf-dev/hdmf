# 09_multi_file: a namespace with two schema files

The namespace has `base.yaml` (`Container`, `Data`) and `things.yaml`. The types in `things.yaml`
use the types in `base.yaml`: `Thing` has `is_a: Container`, and it includes `Data`.

- **The HDMFSL `schema` list is the imports of `namespace.yaml`.** The list keeps the sequence of
  the imports. The `title` and `description` of each file schema are the `title` and `doc` of its
  entry.
- **`things.yaml` imports `base`.** This is necessary, because LinkML must find `Container` and
  `Data` when it reads `things.yaml` alone, for example with `linkml-lint`. The reader does not add
  this import to the HDMFSL `schema` list. Only the imports of `namespace.yaml` make the list.
- HDMFSL does not need this import. HDMF finds the types of all the files in the namespace.
