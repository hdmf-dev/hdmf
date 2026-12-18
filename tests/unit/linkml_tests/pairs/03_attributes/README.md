# 03_attributes: attributes on a group type and on a dataset type

Each HDMFSL attribute is a LinkML slot with the annotation `spec_type: attribute`.

## Differences

- **Required:** an HDMFSL attribute is required if it does not set `required: false`. A LinkML
  slot is optional if it does not set `required: true`.
- **Shape:** HDMFSL `dims` and `shape` are a LinkML `array` with `dimensions`.
- **Dimension labels:** an HDMFSL label such as `rows, columns` is not a valid LinkML `alias`.
  Thus, the `alias` is a valid form (`rows_columns`), and the `description` keeps the HDMFSL label.

## Known limits

- **Only a dataset type can have attributes.** `Measurement` is a dataset type with attributes. A
  named dataset in a group becomes a slot, and a LinkML slot cannot have its own attributes. The
  mapping doc puts this case ("scalar-with-attributes") in "Out of scope". Refer to the proposal in
  `10_dataset_attributes`.
- **A dataset type has no `dtype` or `shape`.** The reader has no mapping for a `dtype` or a
  `shape` on a class. Only a dataset in a group can have them (refer to `04_datasets`). Refer to the
  proposal in `13_dataset_type_dtype`.
