# 01_minimal: the smallest namespace

One group type, `Thing`, and all the HDMFSL namespace fields.

## Why the LinkML files are longer

- **A namespace is a schema with no classes.** LinkML has no namespace. Thus, `namespace.yaml` is a
  schema that imports the file schemas. Its `imports` list is equivalent to the HDMFSL `schema` list.
- **Some imports are not HDMFSL files.** `linkml:types` and `hdmf-linkml-types` define the types
  that the ranges use. The reader uses these types, but it does not add these imports to the HDMFSL
  `schema` list.
- **`hdmf-linkml-types` is a relative path.** LinkML reads an import without a prefix as a path
  from the folder of the schema, plus `.yaml`.
- **Authors are an annotation.** LinkML `contributors` must be URIs or CURIEs. An HDMF author is a
  name and an email.
- **A `name` slot.** Each HDMF object has a name, but HDMFSL does not declare it. LinkML must have
  a slot for it.
- **Fields that you can remove** without a change to the HDMF specs: the schema prefix,
  `default_prefix`, `required: true` on the identifier slot, and the `description` of the `name`
  slot. Keep the `linkml` prefix (refer to `02_inheritance/README.md`).

## `Thing` has no `data_type_inc`

This is correct. A type with no parent type is a root type. HDMF gives it the Python base class
`Container` (in `TypeMap`). The LinkML class has no `is_a` for the same reason.

## Variant `linkml-key/`

The `name` slot uses `key: true`, not `identifier: true` ([decision A](../../../../../docs/linkml_mapping_decisions.md#a-identifier-true-or-key-true-for-the-name-slot)). `identifier` means "unique in all the data". `key` means
"unique in its container", which is the HDMF rule. `linkml-validate` does not check uniqueness for
either form. Thus, the difference is only in the meaning.

## Known limits

- If two file schemas define a class with the same name, LinkML keeps one of them and gives no
  error.
- Dependencies between namespaces (HDMFSL `namespace:` in the `schema` list) have no convention yet.

## Related decisions and questions

In `docs/linkml_mapping_decisions.md`:

- [Decision A](../../../../../docs/linkml_mapping_decisions.md#a-identifier-true-or-key-true-for-the-name-slot): `identifier` or `key` for the `name` slot (variant `linkml-key/`).
- [Question 1](../../../../../docs/linkml_mapping_decisions.md#1-permanent-schema-uris): the schema `id` URIs.
- [Question 2](../../../../../docs/linkml_mapping_decisions.md#2-the-location-of-hdmf-linkml-types): where the `hdmf-linkml-types` import comes from.
- [Question 6](../../../../../docs/linkml_mapping_decisions.md#6-the-reserved-name-slot): an HDMF attribute named `name`.
- [Question 8](../../../../../docs/linkml_mapping_decisions.md#8-prefixes-and-default_prefix-keep-or-remove): the fields `prefixes` and `default_prefix` that you can remove.
