# 04_datasets: named datasets in a group

Each named HDMFSL dataset is a LinkML slot with the annotation `spec_type: dataset`. The `range`
is the dtype, `required` comes from `quantity`, and `array` comes from `dims` and `shape`. A
dataset with more than one possible shape uses `any_of`.

## Why `Thing` declares a `name` slot

`Thing` has no parent type in `hdmf/things.yaml`. Thus, the LinkML class has no `is_a`, and it must
declare the `name` slot. If the class had `is_a: Container`, the reader would make
`data_type_inc: Container`, and the pair would not agree with `hdmf/`.

In a real schema, this repetition is small. `hdmf-common` declares the `name` slot only on
`Container` and `Data`, and the other types use `is_a`. Refer to `fixtures/base.yaml` and
`fixtures/sparse.yaml`.

An extension (for example an NDX) can use `is_a: Container` only when there is a convention for
imports between namespaces. Now this is "Out of scope".

## Other possible forms (not decided)

- **A LinkML-only root class** in `hdmf-linkml-types`, for example `HDMFObject` with the `name`
  slot. The reader must then not change this `is_a` into a `data_type_inc`.
- **A shared `slots: [name]` or a mixin.** The reader does not accept `slots` or `mixins` on a
  class now.
