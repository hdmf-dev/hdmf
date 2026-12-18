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
([decision B](../../../../../docs/linkml_mapping_decisions.md#b-typed-children-as-a-list-inlined_as_list-or-a-dictionary-inlined)).

- **LinkML data:** for a multivalued slot, the children are a dictionary by name, not a list. This
  is like an HDMF group, which keeps its children by name.
- **HDMF:** no change. The reader makes the same specs from the two forms.

## Related decisions and questions

In `docs/linkml_mapping_decisions.md`:

- [Decision B](../../../../../docs/linkml_mapping_decisions.md#b-typed-children-as-a-list-inlined_as_list-or-a-dictionary-inlined): a list or a dictionary for the children (variant `linkml-inlined/`).
