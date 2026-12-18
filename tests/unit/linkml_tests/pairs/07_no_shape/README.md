# 07_no_shape: a dataset with no shape

**HDMF:** a dataset with no `shape` accepts all shapes: a scalar (0 dimensions in HDF5), or an
array with 1, 2, or more dimensions.

```yaml
# hdmf/things.yaml
datasets:
- name: values
  dtype: float
  doc: A dataset with no shape. HDMF accepts a scalar and arrays of all shapes.
```

**LinkML:** a slot holds a scalar or an array, not the two. LinkML data is YAML or JSON, and in
these formats a scalar is not a list. Thus, no single LinkML setting is equivalent to HDMF.

| LinkML slot | Meaning | Folder |
|---|---|---|
| No `array` | One scalar | `linkml/` (current convention) |
| `array: {}` | An array with any number of dimensions | `linkml-empty-array/` |

## Test results

Pydantic classes from `gen-pydantic` (LinkML 1.12.1):

| Value | `linkml/` | `linkml-empty-array/` | HDMF |
|---|---|---|---|
| `1.5` (scalar) | Accepted | Rejected | Accepted |
| `[1.5, 2.5]` (1 dimension) | Rejected | Accepted | Accepted |
| `[[1.5], [2.5]]` (2 dimensions) | Rejected | Accepted | Accepted |

## The equivalent LinkML form

`any_of` means "one of these forms":

```yaml
values:
  range: float
  any_of:
    - array: {}       # an array of any shape
    - range: float    # or a scalar
```

`linkml-lint` accepts this form. But `gen-pydantic` ignores the `array` item: the generated class
accepts `1.5` and rejects `[1.5, 2.5]`. Thus, the problem is in the LinkML tools, not in the
language.

## Effect on HDMF

- **Now:** none. The reader changes each form to "no shape". The pair test shows this.
- **Later:** when LinkML tools validate HDMF data. For example, `Data` and `VectorData` have no
  shape, but in files they are almost always arrays. The current convention rejects them.
  `array: {}` rejects a scalar dataset. Only `any_of` is correct, but the generators do not
  support it.

## Related items

- [Question 3](../../../../../docs/linkml_mapping_decisions.md#3-does-no-shape-mean-a-scalar-or-all-shapes): a scalar or all shapes.
- [Question 4](../../../../../docs/linkml_mapping_decisions.md#4-generators-ignore-arrays-in-any_of): LinkML generators ignore an array in `any_of`.
- `check_shape` in `src/hdmf/validate/validator.py`: the HDMF rule.
- LinkML docs: [arrays](https://linkml.io/linkml/schemas/arrays.html),
  [any shape](https://linkml.io/linkml/schemas/arrays.html#any).
