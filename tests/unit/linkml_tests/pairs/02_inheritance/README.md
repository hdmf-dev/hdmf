# 02_inheritance: parent types

HDMFSL `data_type_inc` is LinkML `is_a`, for group types and dataset types. Only the root classes
(`Container` and `Data`) declare the `name` slot. The child classes get it from `is_a`.

## `prefixes` and `default_prefix`

`linkml/namespace.yaml` has the smallest form that works with all the LinkML tools:

```yaml
prefixes:
  linkml: https://w3id.org/linkml/
```

- **The `linkml` prefix is necessary** for the import `linkml:types`. Without it, the generators
  that use the older LinkML loader fail (for example `gen-python` and `gen-yaml`).
- **The schema prefix and `default_prefix` are not necessary.** LinkML makes the same URIs from
  `id`. Only the generated RDF, OWL, and JSON-LD change: they show full URIs.

## The `imports` in `linkml/things.yaml`

The pair loads without this import, because `namespace.yaml` imports `linkml:types`. But without
it, `linkml-lint` on `things.yaml` gives the error `range 'string' is not defined`. Thus, each file
schema imports the types that it uses.

## Related decisions and questions

In `docs/linkml_mapping_decisions.md`:

- [Question 8](../../../../../docs/linkml_mapping_decisions.md#8-prefixes-and-default_prefix-keep-or-remove): keep or remove `prefixes` and `default_prefix`.
- [Question 2](../../../../../docs/linkml_mapping_decisions.md#2-the-location-of-hdmf-linkml-types): the relative import of `hdmf-linkml-types`.
