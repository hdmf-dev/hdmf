# 12_values: Fixed values and default values

**PROPOSED.** The reader does not read `linkml/` yet. `linkml/PROPOSED` gives the reason. The
test expects the reader to fail with `UnsupportedLinkMLError`. When the reader supports this form,
the test fails until you remove `linkml/PROPOSED`.

The conventions have no mapping for this HDMFSL feature yet. Frequent use in NWB or HDMF:
the attribute `conversion` of `TimeSeries.data` (`default_value: 1.0`).

## The proposed LinkML form

HDMFSL `value` is LinkML `equals_string` (or `equals_number` for a number). HDMFSL `default_value` is LinkML `ifabsent`, with the form `<type>(<value>)`, for example `float(1.0)`. LinkML has no `equals_*` field for a bool or a list.

## Questions for the team

Refer to question 11 in `docs/linkml_mapping_decisions.md`.
