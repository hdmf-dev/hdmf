# 03_attributes: attributes on a group type and on a dataset type

Each HDMFSL attribute is a LinkML slot with the annotation `spec_type: attribute`.

## Differences

- **Required:** an HDMFSL attribute is required if it does not set `required: false`. A LinkML
  slot is optional if it does not set `required: true`.
- **Shape:** HDMFSL `dims` and `shape` are a LinkML `array` with `dimensions`.
- **Dimension labels:** an HDMFSL label such as `rows, columns` is not a valid LinkML `alias`.
  Thus, the `alias` is a valid form (`rows_columns`), and the `description` keeps the HDMFSL label.

## Known limits

- **Only a dataset type can have attributes**, for example `Measurement`. A named dataset in a
  group is a slot, and a LinkML slot cannot have attributes. Refer to the proposal in
  `10_dataset_attributes`.
- **A dataset type has no `dtype` or `shape`.** A class has no `range` or `array`. Refer to the
  proposal in `13_dataset_type_dtype`.

## Related decisions and questions

In `docs/linkml_mapping_decisions.md`:

- [Question 5](../../../../../docs/linkml_mapping_decisions.md#5-dimension-labels-as-written): the dimension labels in `alias` and `description`.
- [Question 7](../../../../../docs/linkml_mapping_decisions.md#7-annotation-tag-names): the name of the `spec_type` annotation.
- [Question 9](../../../../../docs/linkml_mapping_decisions.md#9-a-named-dataset-with-attributes): attributes on a named dataset (`10_dataset_attributes`).
- [Question 12](../../../../../docs/linkml_mapping_decisions.md#12-dtype-and-shape-of-a-dataset-type): the `dtype` and `shape` of a dataset type (`13_dataset_type_dtype`).
