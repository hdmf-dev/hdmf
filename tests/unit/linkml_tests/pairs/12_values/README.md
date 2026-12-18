# 12_values: fixed values and default values

**PROPOSED.** The conventions have no mapping for this feature yet, and the reader does not read
`linkml/`. When the reader supports it, remove `linkml/PROPOSED`. Used in NWB or HDMF:
the attribute `conversion` of `TimeSeries.data` (`default_value: 1.0`).

## The proposed LinkML form

HDMFSL `value` is LinkML `equals_string` (or `equals_number` for a number). HDMFSL `default_value`
is LinkML `ifabsent`, with the form `<type>(<value>)`, for example `float(1.0)`. LinkML has no
`equals_*` field for a bool or a list.

## Related decisions and questions

In `docs/linkml_mapping_decisions.md`:

- [Question 11](../../../../../docs/linkml_mapping_decisions.md#11-fixed-values-and-default-values): `equals_*` for `value`, and `ifabsent` for `default_value`.
