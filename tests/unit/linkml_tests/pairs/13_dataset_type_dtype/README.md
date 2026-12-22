# 13_dataset_type_dtype: `dtype` and `shape` of a dataset type

**PROPOSED.** The conventions have no mapping for this feature yet, and the reader does not read
`linkml/`. When the reader supports it, remove `linkml/PROPOSED`. Used in NWB or HDMF:
`ElementIdentifiers` and `VectorIndex` in `hdmf-common`.

## The proposed LinkML form

A LinkML class has no `range` or `array`. Thus, the dtype and the shape of a dataset type go in a
slot named `value` (annotation `spec_type: value`), as in nwb-linkml. A child type
(`SortedIdentifiers`) gets the slot from `is_a`. `Label` has a dtype and no shape (refer to
`07_no_shape`).

## Related decisions and questions

In `docs/linkml_mapping_decisions.md`:

- [Question 12](../../../../../docs/linkml_mapping_decisions.md#12-dtype-and-shape-of-a-dataset-type): the `value` slot for the dtype and shape.
- [Question 3](../../../../../docs/linkml_mapping_decisions.md#3-does-no-shape-mean-a-scalar-or-all-shapes): `Label` has no shape.
