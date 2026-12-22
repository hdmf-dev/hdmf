# HDMFSL and LinkML pairs

Each directory defines one small namespace two times: in HDMFSL (`hdmf/`) and in LinkML
(`linkml/`, which follows `docs/source/linkml-mapping.rst`). Each pair shows one feature. To see
the differences, compare the two folders:

```
diff -r 03_attributes/hdmf 03_attributes/linkml
```

Folder types:

- `linkml-<variant>/`: a different LinkML form for a team decision. It gives the same HDMF specs as
  `linkml/`.
- A `linkml*/` folder with a `PROPOSED` file: a proposed form for an HDMFSL feature that has no
  mapping yet. The reader does not read it. The `PROPOSED` file gives the reason.

`test_pairs.py` loads `hdmf/` with `YAMLSpecReader` and each `linkml*/` folder with
`LinkMLSpecReader`. Then it compares the JSON of these items, which must be identical:

- The namespace.
- The specs of each source file, as written.
- The spec of each type, after HDMF resolves the parent types.

The test also loads each `linkml*/` folder with the LinkML `SchemaView`. This finds an incorrect
import, parent class, or slot range. For a `PROPOSED` folder, the test expects the reader to fail.

The case `fixtures` also compares the LinkML fixtures in `../fixtures/` with `base.yaml` and
`sparse.yaml` of the hdmf-common schema in HDMF (`src/hdmf/common/hdmf-common-schema/common/`).
`../fixtures/hdmfsl/namespace.yaml` is the HDMFSL namespace that lists these two files.

To run one pair: `just verify 03_attributes`. To run the fixtures: `just verify fixtures`. To run
all: `just all`. To add a pair, make a
directory with an `hdmf/` folder and a `linkml/` folder. The test finds it automatically.

| Pair | Feature | Variants, and the related item in [`docs/linkml_mapping_decisions.md`](../../../../docs/linkml_mapping_decisions.md) |
|---|---|---|
| `01_minimal` | All the namespace fields, one group type, and the `name` slot | `linkml-key`: `key`, not `identifier` ([decision A](../../../../docs/linkml_mapping_decisions.md#a-identifier-true-or-key-true-for-the-name-slot)) |
| `02_inheritance` | `data_type_inc` and `is_a`, for groups and datasets | [Question 8](../../../../docs/linkml_mapping_decisions.md#8-prefixes-and-default_prefix-keep-or-remove): `prefixes` |
| `03_attributes` | Attributes on a group type and on a dataset type: required, optional, with a shape | [Question 5](../../../../docs/linkml_mapping_decisions.md#5-dimension-labels-as-written): dimension labels |
| `04_datasets` | Named datasets: quantity, dims, shape, and more than one shape (`any_of`) | [Question 4](../../../../docs/linkml_mapping_decisions.md#4-generators-ignore-arrays-in-any_of): `any_of` |
| `05_includes` | Children that have a type and no name, with quantity 1, `?`, `*`, and `+` | `linkml-inlined`: `inlined`, not `inlined_as_list` ([decision B](../../../../docs/linkml_mapping_decisions.md#b-typed-children-as-a-list-inlined_as_list-or-a-dictionary-inlined)) |
| `06_names` | A fixed `name` and a `default_name` for a type | |
| `07_no_shape` | A dataset with no shape | `linkml-empty-array`: `array: {}` ([question 3](../../../../docs/linkml_mapping_decisions.md#3-does-no-shape-mean-a-scalar-or-all-shapes)) |
| `08_dtypes` | Each HDMFSL dtype spelling, and no dtype (`AnyType`) | `linkml-date-or-datetime`: `isodatetime` and a `dtype` annotation for `date` and `datetime`. It has its own `hdmf-linkml-types.yaml`. Refer to [question 7](../../../../docs/linkml_mapping_decisions.md#7-annotation-tag-names) for the annotation |
| `09_multi_file` | A namespace with two schema files | [Question 2](../../../../docs/linkml_mapping_decisions.md#2-the-location-of-hdmf-linkml-types): `hdmf-linkml-types` import |
| `10_dataset_attributes` | PROPOSED: a named dataset with attributes | [Question 9](../../../../docs/linkml_mapping_decisions.md#9-a-named-dataset-with-attributes) |
| `11_untyped_group` | PROPOSED: a named group with no type | [Question 10](../../../../docs/linkml_mapping_decisions.md#10-a-named-group-with-no-type) |
| `12_values` | PROPOSED: `value` and `default_value` | [Question 11](../../../../docs/linkml_mapping_decisions.md#11-fixed-values-and-default-values) |
| `13_dataset_type_dtype` | PROPOSED: the `dtype` and `shape` of a dataset type | [Question 12](../../../../docs/linkml_mapping_decisions.md#12-dtype-and-shape-of-a-dataset-type) |

Each pair has its own namespace, `pair-<feature>`. The LinkML folders import
`../../../fixtures/hdmf-linkml-types`. LinkML reads an import with no prefix as a path from the
folder of the schema. Thus, all LinkML tools can load each folder, and the pairs share one copy of
the file.

Differences in all the pairs:

- Each LinkML schema must have an `id`. It also has `prefixes` and `imports`. HDMFSL has no
  equivalent fields.
- Each LinkML root class has a `name` slot. HDMFSL does not declare the name of an object.
- HDMFSL has a list for attributes, a list for datasets, and a list for groups. LinkML has one
  `attributes` map. A `spec_type` annotation on each slot gives the HDMFSL list.
- An HDMFSL attribute is required if it does not set `required: false`. A LinkML slot is optional if
  it does not set `required: true`.
