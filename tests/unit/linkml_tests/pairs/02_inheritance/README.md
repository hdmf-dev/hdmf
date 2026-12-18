# 02_inheritance: parent types

HDMFSL `data_type_inc` is LinkML `is_a`, for group types and dataset types. Only the root classes
(`Container` and `Data`) declare the `name` slot. The child classes get it from `is_a`.

## `prefixes` and `default_prefix`

`linkml/namespace.yaml` has the smallest form that works with all the LinkML tools:

```yaml
prefixes:
  linkml: https://w3id.org/linkml/
```

- **The `linkml` prefix is necessary.** The import `linkml:types` uses it. The generators that use
  the older LinkML loader (`gen-python`, `gen-yaml`, `gen-jsonld-context`, `gen-rdf`, and others)
  fail without it: `Unknown CURIE prefix: linkml`. `SchemaView`, the reader, and `linkml-lint` do
  not need it.
- **The schema prefix and `default_prefix` are not necessary.** Without them, LinkML makes the same
  URIs from `id`. Only the generated RDF, OWL, and JSON-LD change: they show full URIs.

Refer to open question 8 in `docs/linkml_mapping_decisions.md`.

## The `imports` in `linkml/things.yaml`

`things.yaml` imports `linkml:types`. The pair loads without this import, because
`namespace.yaml` imports `linkml:types`. But without it, `linkml-lint` on `things.yaml` alone
fails: `range 'string' is not defined`. Thus, each file schema imports the types that it uses.

## `just verify 02_inheritance`

This loads `hdmf/` and `linkml/`, compares the HDMF spec JSON item by item, and shows `SAME` or
`DIFF` for each item. Use `--json` to show the JSON.
