# 05_includes: child objects that have a type and no name

An HDMFSL include (`data_type_inc` with no `name`) is a LinkML slot whose `range` is a class. The
slot name comes from the type name (for example `thing` for `Thing`). The reader does not use the
slot name.

| HDMFSL `quantity` | LinkML |
|---|---|
| `1` (or no quantity) | `required: true` |
| `?` | no `required` |
| `*` | `multivalued: true` |
| `+` | `multivalued: true`, `required: true` |

## Variant `linkml-inlined/`

The only change: each include slot uses `inlined: true`, not `inlined_as_list: true`
(decision B in `docs/linkml_mapping_decisions.md`).

- **Effect on LinkML data:** for a multivalued slot, the children are a dictionary with the name as key, not a list. A
  dictionary is like the HDMF form, where a group keeps its children by name.
- **Effect on HDMF:** none. The reader makes the same HDMF specs from the two forms.
