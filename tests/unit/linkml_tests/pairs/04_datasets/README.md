# 04_datasets: named datasets in a group

Each named HDMFSL dataset is a LinkML slot with the annotation `spec_type: dataset`. The `range`
is the dtype, `required` comes from `quantity`, and `array` comes from `dims` and `shape`. A
dataset with more than one possible shape uses `any_of`.

## Why `Thing` declares a `name` slot

`Thing` has no parent type in `hdmf/things.yaml`. Thus, the LinkML class has no `is_a`, and it must
declare the `name` slot. With `is_a: Container`, the reader makes `data_type_inc: Container`, and
the pair does not agree with `hdmf/`.

In a real schema, this repetition is small. `hdmf-common` declares the `name` slot only on
`Container` and `Data` (refer to `fixtures/base.yaml`). An extension (for example an NDX) can use
`is_a: Container` only when imports between namespaces have a convention. Now they are "Out of
scope".

## Other possible forms (not decided)

- **A LinkML-only root class** in `hdmf-linkml-types`, for example `HDMFObject` with the `name`
  slot. The reader must then not change this `is_a` into a `data_type_inc`.
- **A shared `slots: [name]` or a mixin.** The reader does not accept `slots` or `mixins` on a
  class now.

## Related decisions and questions

In `docs/linkml_mapping_decisions.md`:

- [Question 4](../../../../../docs/linkml_mapping_decisions.md#4-generators-ignore-arrays-in-any_of): LinkML generators ignore the array forms in `any_of`.
- [Question 5](../../../../../docs/linkml_mapping_decisions.md#5-dimension-labels-as-written): the dimension labels in `alias`.
- [Question 6](../../../../../docs/linkml_mapping_decisions.md#6-the-reserved-name-slot): the `name` slot is reserved.
- [Question 7](../../../../../docs/linkml_mapping_decisions.md#7-annotation-tag-names): the name of the `spec_type` annotation.
