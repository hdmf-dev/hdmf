# 10_dataset_attributes: A named dataset in a group, with attributes

**PROPOSED.** The reader does not read `linkml/` yet. `linkml/PROPOSED` gives the reason. The
test expects the reader to fail with `UnsupportedLinkMLError`. When the reader supports this form,
the test fails until you remove `linkml/PROPOSED`.

The conventions have no mapping for this HDMFSL feature yet. Frequent use in NWB or HDMF:
`TimeSeries.data` (attributes `unit`, `conversion`, and others).

## The proposed LinkML form

The dataset `data` of `Recording` has the attributes `unit` and `conversion`. A LinkML slot cannot have attributes. Thus, the slot `data` has a *nested class*, `Recording__data`, as its range. The nested class is not an HDMF type (annotation `nested: true`). It has the values of the dataset in a `value` slot (question 12) and the attributes as attribute slots.

## Questions for the team

Refer to question 9 in `docs/linkml_mapping_decisions.md`.
