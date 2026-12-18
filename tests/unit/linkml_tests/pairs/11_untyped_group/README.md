# 11_untyped_group: a named group with no type

**PROPOSED.** The conventions have no mapping for this feature yet, and the reader does not read
`linkml/`. When the reader supports it, remove `linkml/PROPOSED`. Used in NWB or HDMF:
the groups `general`, `stimulus`, and `processing` of `NWBFile`.

## The proposed LinkML form

The group `settings` of `Session` has no type, and it has an attribute and a dataset. The slot
`settings` has the nested class `Session__settings` as its range. This is the same convention as in
`10_dataset_attributes`, with `spec_type: group`. The slot has no `required: true`, because the
HDMFSL quantity is `?`.

## Related decisions and questions

In `docs/linkml_mapping_decisions.md`:

- [Question 10](../../../../../docs/linkml_mapping_decisions.md#10-a-named-group-with-no-type): the nested class for a group with no type.
- [Question 9](../../../../../docs/linkml_mapping_decisions.md#9-a-named-dataset-with-attributes): the same nested-class convention.
