# 13_dataset_type_dtype: `dtype` and `shape` of a dataset type

**PROPOSED.** The reader does not read `linkml/` yet. `linkml/PROPOSED` gives the reason. The
test expects the reader to fail with `UnsupportedLinkMLError`. When the reader supports this form,
the test fails until you remove `linkml/PROPOSED`.

The conventions have no mapping for this HDMFSL feature yet. Frequent use in NWB or HDMF:
`ElementIdentifiers` and `VectorIndex` in `hdmf-common`.

## The proposed LinkML form

A LinkML class has no `range` or `array`. Thus, the dtype and the shape of a dataset type go in a slot named `value` (annotation `spec_type: value`), as in nwb-linkml. A child type (`SortedIdentifiers`) gets the slot from `is_a`. `Label` has a dtype and no shape (refer to `07_no_shape`).

## Questions for the team

Refer to question 12 in `docs/linkml_mapping_decisions.md`.
