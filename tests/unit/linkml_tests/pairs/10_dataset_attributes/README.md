# 10_dataset_attributes: a named dataset in a group, with attributes

**PROPOSED.** The conventions have no mapping for this feature yet, and the reader does not read
`linkml/`. When the reader supports it, remove `linkml/PROPOSED`. Used in NWB or HDMF:
`TimeSeries.data` (attributes `unit`, `conversion`, and others).

## The proposed LinkML form

The dataset `data` of `Recording` has the attributes `unit` and `conversion`. A LinkML slot cannot
have attributes. Thus, the slot `data` has a *nested class*, `Recording__data`, as its range. The
nested class is not an HDMF type (annotation `nested: true`). It has the values of the dataset in a
`value` slot (question 12) and the attributes as attribute slots.

## Related decisions and questions

In `docs/linkml_mapping_decisions.md`:

- [Question 9](../../../../../docs/linkml_mapping_decisions.md#9-a-named-dataset-with-attributes): the nested class for a dataset with attributes.
- [Question 12](../../../../../docs/linkml_mapping_decisions.md#12-dtype-and-shape-of-a-dataset-type): the `value` slot.
