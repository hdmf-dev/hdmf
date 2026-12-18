# HDMFSL and LinkML pairs

Each directory in this folder defines one small namespace two times. The `hdmf/` folder uses the
HDMF Schema Language (HDMFSL). The `linkml/` folder uses LinkML and follows
`docs/source/linkml-mapping.rst`. Each pair shows one feature. To see the differences between the
two languages for a feature, compare the two folders:

```
diff -r 03_attributes/hdmf 03_attributes/linkml
```

A `linkml-<variant>/` folder shows a different LinkML form. The team must decide between this form
and the form in `linkml/`. The two forms give the same HDMF specs. Thus, the only difference is in
the LinkML text.

`test_pairs.py` loads each folder. It uses the HDMF `YAMLSpecReader` for `hdmf/` and
`LinkMLSpecReader` for each `linkml*/` folder. Then it compares the specs as JSON. The JSON must be
identical. The test compares these items:

- The namespace.
- The specs of each source file, before HDMF resolves the parent types.
- The spec of each type, after HDMF resolves the parent types.

The test also loads each `linkml*/` folder with the LinkML `SchemaView`, as LinkML itself reads it.
This check finds an import, a parent class or a slot range that is not correct.

A `linkml*/` folder that has a `PROPOSED` file shows a proposed LinkML form for an HDMFSL feature
that has no mapping yet. The reader does not read this form. The `PROPOSED` file gives the reason.
The test expects the reader to fail, and `just verify` shows the folder as `PROPOSED`. The LinkML
`SchemaView` must still load the folder.

To add a pair, make a new directory with an `hdmf/` folder and a `linkml/` folder. The test finds
the new pair automatically.

| Pair | Feature | Variants and the decision that they help |
|---|---|---|
| `01_minimal` | The namespace fields (`full_name`, `author`, `contact`, and the `title` and `doc` of a file), one group type, and the `name` slot | `linkml-key`: the `name` slot uses `key`, not `identifier` (decision A) |
| `02_inheritance` | `data_type_inc` and `is_a`, for groups and datasets | |
| `03_attributes` | Required attributes and optional attributes on a group type and on a dataset type, attribute shapes, and a dimension label that is not a valid identifier | |
| `04_datasets` | Datasets with names: quantity, dims and shape, a shape without dims, and more than one possible shape (`any_of`) | |
| `05_includes` | Child objects that have a type and no name, with quantity 1, `?`, `*`, and `+` | `linkml-inlined`: `inlined` (a dictionary with the name as key), not `inlined_as_list` (decision B) |
| `06_names` | A fixed `name` and a `default_name` for a type | |
| `07_no_shape` | A dataset with no shape | `linkml-empty-array`: `array: {}`, not a slot with no `array` (open question about "no shape") |
| `08_dtypes` | Each HDMFSL dtype spelling, and a dataset with no dtype (`AnyType`) | `linkml-date-or-datetime`: `date` and `datetime` use range `isodatetime` (a `date_or_datetime`) and a `dtype` annotation. The `linkml/` folder uses the built-in LinkML `date` and `datetime`. Each built-in type accepts only one of the two forms that HDMF accepts (open question about dates). This variant has its own `hdmf-linkml-types.yaml` |
| `09_multi_file` | A namespace with two schema files. The types in one file use the types in the other file | |
| `10_dataset_attributes` | PROPOSED: a named dataset in a group, with attributes (a nested class) | Question 9 |
| `11_untyped_group` | PROPOSED: a named group with no type (a nested class) | Question 10 |
| `12_values` | PROPOSED: fixed values (`value`) and default values (`default_value`) | Question 11 |
| `13_dataset_type_dtype` | PROPOSED: the `dtype` and `shape` of a dataset type (a `value` slot) | Question 12 |

Each pair has its own namespace, `pair-<feature>`, and one schema file, `things.yaml`. The LinkML
folders import `../../../fixtures/hdmf-linkml-types`. LinkML reads an import without a prefix as a
path from the folder of the schema. Thus, each folder loads with all LinkML tools, for example
`linkml-lint`, and each pair does not need a copy of the file. A variant that changes the dtype
types has its own `hdmf-linkml-types.yaml` and imports it with the name `hdmf-linkml-types`.

These differences occur in all the pairs:

- The LinkML namespace schema and file schemas must have an `id`. They also have `prefixes` and
  `imports`. HDMFSL has no equivalent fields.
- Each LinkML root class has a `name` slot. HDMFSL has no equivalent, because each HDMF object has a
  name.
- HDMFSL has a separate list for attributes, a separate list for datasets, and a separate list for
  groups. LinkML puts all of them in one `attributes` map. A `spec_type` annotation on each slot
  shows the HDMFSL list.
- An HDMFSL attribute is required if it does not set `required: false`. A LinkML slot is optional if
  it does not set `required: true`.
