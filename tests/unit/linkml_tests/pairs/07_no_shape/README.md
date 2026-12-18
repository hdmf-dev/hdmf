# 07_no_shape: a dataset with no shape

This pair shows a difference between HDMF and LinkML that the conventions do not solve yet. The
difference is about a dataset or an attribute that has no `shape`.

## The difference

**HDMF:** a dataset that has no `shape` accepts all shapes. A scalar is permitted, and an array
with 1, 2, or more dimensions is permitted. In HDF5, a scalar is a dataset with 0 dimensions.

```yaml
# hdmf/things.yaml
datasets:
- name: values
  dtype: float
  doc: A dataset with no shape. HDMF accepts a scalar and arrays of all shapes.
```

**LinkML:** a slot is a scalar or an array. You must select one of the two:

| LinkML slot | Meaning | Folder |
|---|---|---|
| No `array` | One scalar value | `linkml/` (the current convention) |
| `array: {}` | An array (a list of lists) with any number of dimensions | `linkml-empty-array/` |

LinkML data is YAML or JSON. In these formats, a scalar is not a list. Thus, LinkML does not
accept a scalar as an array, and `array: {}` does not accept a scalar.

LinkML has no single setting for "a scalar or an array of any shape". Thus, neither folder is
equivalent to HDMF.

## Test results

The values below were tested with the Pydantic classes from `gen-pydantic` (LinkML 1.12.1).

| Value | `linkml/` (no `array`) | `linkml-empty-array/` (`array: {}`) | HDMF |
|---|---|---|---|
| `1.5` (scalar) | Accepted | Rejected | Accepted |
| `[1.5, 2.5]` (1 dimension) | Rejected | Accepted | Accepted |
| `[[1.5], [2.5]]` (2 dimensions) | Rejected | Accepted | Accepted |

## The LinkML form that is equivalent to HDMF

LinkML can show "a scalar or an array" with `any_of`, which means "one of these forms":

```yaml
values:
  range: float
  any_of:
    - array: {}       # an array of any shape
    - range: float    # or a scalar
```

`linkml-lint` accepts this form. But `gen-pydantic` ignores the `array` item in `any_of`. The
generated class accepts `1.5` and rejects `[1.5, 2.5]`. Thus, the problem is not in the LinkML
language. The problem is in the LinkML tools.

## Effect on HDMF

- **Now:** no effect. The reader changes each form back to "no shape". Thus, `linkml/` and
  `linkml-empty-array/` give the same HDMF specs as `hdmf/`. The pair test shows this.
- **Later:** an effect when LinkML tools validate HDMF data. For example, `Data` and its child
  types (such as `VectorData`) have no shape, but in files they are almost always arrays. With
  the current convention, LinkML validation rejects them. With `array: {}`, LinkML validation
  rejects a scalar dataset. Only `any_of` is correct, but the generators do not support it.

## Related items

- Open question 3, "Does 'no shape' mean scalar or any shape?", and open question 4, "Generators
  ignore arrays inside `any_of`", in `docs/linkml_mapping_decisions.md`.
- `check_shape` in `src/hdmf/validate/validator.py`: the HDMF rule that accepts all shapes when a
  spec has no `shape`.
- LinkML documentation: [arrays](https://linkml.io/linkml/schemas/arrays.html) and
  [any shape](https://linkml.io/linkml/schemas/arrays.html#any).
