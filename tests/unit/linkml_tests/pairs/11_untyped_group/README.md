# 11_untyped_group: A named group with no type

**PROPOSED.** The reader does not read `linkml/` yet. `linkml/PROPOSED` gives the reason. The
test expects the reader to fail with `UnsupportedLinkMLError`. When the reader supports this form,
the test fails until you remove `linkml/PROPOSED`.

The conventions have no mapping for this HDMFSL feature yet. Frequent use in NWB or HDMF:
the groups `general`, `stimulus`, and `processing` of `NWBFile`.

## The proposed LinkML form

The group `settings` of `Session` has no type, and it has an attribute and a dataset. The slot `settings` has the nested class `Session__settings` as its range. This is the same convention as in `10_dataset_attributes`, with `spec_type: group`. The slot has no `required: true`, because the HDMFSL quantity is `?`.

## Questions for the team

Refer to question 10 in `docs/linkml_mapping_decisions.md`.
