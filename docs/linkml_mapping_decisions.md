## Decisions and open questions for the LinkML mapping conventions

This document lists the choices in the conventions that the team must confirm before the reader and the writer use them. Each item has an example, the options, and links. "Checked" shows a fact that we tested with `linkml-runtime` 1.12.1 and the `linkml` tools (`linkml-lint`, `gen-pydantic`, `gen-json-schema`, and others).

- **Decisions for the team** (A, B): the two options give the same `Spec`. The choice changes the LinkML data and how other LinkML tools use it.
- **Open questions** (1–12): not decided. Questions 1–8 do not change the `Spec` of the test namespace. Questions 9–12 are HDMFSL features that have no mapping yet. Each one has a pair with a proposed LinkML form in `tests/unit/linkml_tests/pairs/`.

The last section compares the conventions with [nwb-linkml](https://github.com/p2p-ld/nwb-linkml), which also changes the HDMF and NWB schemas into LinkML.

| # | Item | Changes the `Spec` round trip? | Decide before |
|---|---|---|---|
| A | `identifier` or `key` for the `name` slot | No | LinkML data or RDF output |
| B | Typed children as a list or a dictionary | No | LinkML data |
| 1 | Permanent schema URIs | No | The first published LinkML schema |
| 2 | The location of `hdmf-linkml-types` | No, but it changes how schemas load | Loading more than one namespace |
| 3 | "No shape": a scalar or all shapes? | No | Validation with LinkML tools |
| 4 | Generators ignore arrays in `any_of` | No | Use of code that LinkML generators make (for example Pydantic classes) |
| 5 | Dimension labels as written | No | A generator that needs identifiers |
| 6 | The reserved `name` slot | Only if an attribute is named `name` | Conversion of extensions |
| 7 | Annotation tag names (`spec_type`) | No | We add more annotations |
| 8 | `prefixes` and `default_prefix`: keep or remove | No, but some generators need the `linkml` prefix | Users run LinkML generators |
| 9 | A named dataset with attributes | Yes: no mapping yet | Reading NWB core (`TimeSeries.data`) |
| 10 | A named group with no type | Yes: no mapping yet | Reading NWB core (`NWBFile`) |
| 11 | Fixed values and default values (`value`, `default_value`) | Yes: no mapping yet | Reading NWB core |
| 12 | `dtype` and `shape` of a dataset type | Yes: no mapping yet | Reading `hdmf-common` (`ElementIdentifiers`, `VectorData`) |

---

## Decisions for the team

### A. `identifier: true` or `key: true` for the `name` slot

**Files:** [`pairs/01_minimal/linkml/things.yaml`](../tests/unit/linkml_tests/pairs/01_minimal/linkml/things.yaml), [`pairs/01_minimal/linkml-key/things.yaml`](../tests/unit/linkml_tests/pairs/01_minimal/linkml-key/things.yaml), [`reader.py`](../src/hdmf/spec/linkml/reader.py) (`NAME_SLOT`)

**The difference:** one word in the `name` slot. Pair: `pairs/01_minimal/` (`linkml/` and `linkml-key/`).

<table>
<tr><th>HDMFSL</th><th>LinkML: <code>identifier</code> (current)</th><th>LinkML: <code>key</code></th></tr>
<tr><td>

```yaml
groups:
- data_type_def: Container
  doc: The root group type.
  # No name field: each HDMF object
  # has a name in the file.
```

</td><td>

```yaml
Container:
  description: The root group type.
  annotations:
    spec_type: group
  attributes:
    name:
      identifier: true
      range: string
      required: true
```

</td><td>

```yaml
Container:
  description: The root group type.
  annotations:
    spec_type: group
  attributes:
    name:
      key: true
      range: string
      required: true
```

</td></tr>
</table>

**What the word means.** Two objects in different groups can have the same name in HDMF:

<table>
<tr><th>HDMF file</th><th>LinkML data (the same for the two options)</th></tr>
<tr><td>

```
container/
  matrix_a/
    data
  matrix_b/
    data
```

</td><td>

```yaml
name: container
children:
  - name: matrix_a
    data: {name: data}
  - name: matrix_b
    data: {name: data}
```

</td></tr>
</table>

- [`identifier`](https://linkml.io/linkml-model/latest/docs/identifier/): the name is unique in **all** the data. Thus, the two `data` objects are one object. In RDF and JSON-LD, they become one node.
- [`key`](https://linkml.io/linkml-model/latest/docs/key/): the name is unique only **in its container**. This is the HDMF rule.

`linkml-validate` does not check uniqueness for the two options (checked). The two options permit a dictionary of children (B, [inlining as a dictionary](https://linkml.io/linkml/schemas/inlining.html#inlining-as-a-dictionary)). The reader gives the same `Spec` for the two options.

| Option | For | Against |
|---|---|---|
| `identifier: true` (current) | Same as [nwb-linkml](https://nwb-linkml.readthedocs.io/en/latest/api/nwb_linkml/adapters/dataset.html); most tools expect an identifier | Names are not unique in all the HDMF data; objects with the same name become one in RDF output |
| `key: true` | The same rule as HDMF; permits a dictionary of children | Different from nwb-linkml; not frequent in LinkML examples |

**Recommended:** `key: true`. It has the HDMF meaning (a name is unique in its parent), and it is a one-word change.

### B. Typed children as a list (`inlined_as_list`) or a dictionary (`inlined`)

**Files:** [`pairs/05_includes/linkml/things.yaml`](../tests/unit/linkml_tests/pairs/05_includes/linkml/things.yaml), [`pairs/05_includes/linkml-inlined/things.yaml`](../tests/unit/linkml_tests/pairs/05_includes/linkml-inlined/things.yaml)

**The difference:** one word on each include slot. The `Spec` is the same. Only the LinkML data changes. Pair: `pairs/05_includes/` (`linkml/` and `linkml-inlined/`).

**The schema.** `DynamicTable` in `hdmf-common` (`table.yaml`) has zero or more `VectorData` columns. Only the `VectorData` include is shown. The `name` slot comes from `Container` (`is_a`).

<table>
<tr><th>HDMFSL</th><th>LinkML: list (current)</th><th>LinkML: dictionary</th></tr>
<tr><td>

```yaml
groups:
- data_type_def: DynamicTable
  data_type_inc: Container
  doc: A group containing multiple datasets ...
  datasets:
  - data_type_inc: VectorData
    doc: Vector columns, including index columns,
      of this dynamic table.
    quantity: '*'
  # colnames, description, id, and
  # meanings_tables not shown
```

</td><td>

```yaml
DynamicTable:
  is_a: Container
  description: A group containing multiple datasets ...
  annotations:
    spec_type: group
  attributes:
    vector_data:
      description: Vector columns, including index columns, of this dynamic table.
      range: VectorData
      multivalued: true
      inlined_as_list: true
      annotations:
        spec_type: dataset
    # colnames, description, id, and meanings_tables not shown
```

</td><td>

```yaml
DynamicTable:
  is_a: Container
  description: A group containing multiple datasets ...
  annotations:
    spec_type: group
  attributes:
    vector_data:
      description: Vector columns, including index columns, of this dynamic table.
      range: VectorData
      multivalued: true
      inlined: true
      annotations:
        spec_type: dataset
    # colnames, description, id, and meanings_tables not shown
```

</td></tr>
</table>

**The data.** A `trials` table with the columns `start_time` and `stop_time`. The values of the columns are not shown (question 12).

<table>
<tr><th>HDMF file</th><th>LinkML data: list</th><th>LinkML data: dictionary</th></tr>
<tr><td>

```
trials/           DynamicTable
  start_time      VectorData
  stop_time       VectorData
```

</td><td>

```yaml
name: trials
vector_data:
  - name: start_time
  - name: stop_time
```

</td><td>

```yaml
name: trials
vector_data:
  start_time: {}
  stop_time: {}
```

</td></tr>
</table>

`linkml-validate` with this example (checked). The `05_includes` pair gives the same results:

| Data | List schema | Dictionary schema |
|---|---|---|
| List | No issues | Error |
| Dictionary | Error | No issues |
| List with two columns named `start_time` | **No issues** (HDMF does not permit this) | Not possible: a dictionary has one entry for each name |

Docs: [inlining as a list](https://linkml.io/linkml/schemas/inlining.html#inlining-as-a-list), [inlining as a dictionary](https://linkml.io/linkml/schemas/inlining.html#inlining-as-a-dictionary).

| Option | For | Against |
|---|---|---|
| List (current) | Simple; keeps the sequence; works with or without a key | Permits two children with the same name (HDMF does not); a tool must read the list to find a child by name |
| Dictionary | The same as an HDMF group (children by name); two children cannot have the same name | The `name` slot must be a key or an identifier (A); some formats do not keep the sequence of a dictionary |

**Recommended:** Dictionary (`inlined: true`). It is the same as an HDMF group, and two children cannot have the same name.

---

## Open questions

### 1. Permanent schema URIs

**Files:** [`fixtures/base.yaml`](../tests/unit/linkml_tests/fixtures/base.yaml), [`fixtures/sparse.yaml`](../tests/unit/linkml_tests/fixtures/sparse.yaml), [`pairs/09_multi_file/linkml/`](../tests/unit/linkml_tests/pairs/09_multi_file/linkml/)

**Now:** temporary URIs in `https://w3id.org/hdmf/test/`, for example `id: https://w3id.org/hdmf/test/sparse`.

**Why it is important.** LinkML makes a URI for each class and slot from the schema `id` ([URIs and mappings](https://linkml.io/linkml/schemas/uris-and-mappings.html)). With the current fixtures (checked):

```
CSRMatrix  -> https://w3id.org/hdmf/test/sparse/CSRMatrix
Container  -> https://w3id.org/hdmf/test/base/Container
```

These URIs go into RDF, JSON-LD, and OWL output, and into the data of other users. If we change them later, those references break. The reader does not use them. `w3id.org/hdmf/` is not registered now. Thus, these URLs do not open.

| Option | Example | For | Against |
|---|---|---|---|
| w3id.org redirect | `https://w3id.org/hdmf/hdmf-common/sparse` | Permanent; LinkML uses `w3id.org/linkml/`; the target can move | One PR to [perma-id/w3id.org](https://github.com/perma-id/w3id.org); needs an owner |
| GitHub Pages | `https://hdmf-dev.github.io/linkml/hdmf-common/sparse` | We control it; it can show the YAML | If the site moves, the URIs break |
| Schema docs on Read the Docs | `https://hdmf-common-schema.readthedocs.io/...` | Exists now | These URLs are pages for one version, not identifiers |

**To decide:** Do we want permanent URIs now? Do we put the version in the path (`.../hdmf-common/1.10.0/sparse`) or only in the `version` field? Who owns the redirect? The mapping doc says that we will decide this with the LinkML team. It is here as a reminder.

**Recommended:** A w3id.org redirect, with the version only in the `version` field. The URIs stay permanent, and LinkML uses the same service.

### 2. The location of `hdmf-linkml-types`

**Files:** [`fixtures/hdmf-linkml-types.yaml`](../tests/unit/linkml_tests/fixtures/hdmf-linkml-types.yaml), [`pairs/09_multi_file/linkml/`](../tests/unit/linkml_tests/pairs/09_multi_file/linkml/), [`reader.py`](../src/hdmf/spec/linkml/reader.py) (`TYPES_SCHEMA_NAME`)

**Why the import is necessary.** A LinkML range must have a definition. `hdmf-linkml-types` defines the HDMFSL dtypes (for example `uint32`) as LinkML types. HDMFSL has these dtypes in the language, not in a schema file. Thus, the reader uses these types for each range, but it does not add this import to the HDMFSL `schema` list. The reader finds the types schema by its name, not by the import text. Thus, the import can be a name, a relative path, or a URI.

**Now:** each schema in `fixtures/` imports it by name (`imports: [hdmf-linkml-types]`). LinkML finds the file in the folder of the schema ([local imports](https://linkml.io/linkml/schemas/imports.html#local-imports)). The pairs import one copy with a relative path (`../../../fixtures/hdmf-linkml-types`).

**The problem.** This works for one namespace in one folder. If each namespace has its own copy, the copies can become different:

```
hdmf-common/        hdmf-linkml-types.yaml   (copy A)
ndx-my-extension/   hdmf-linkml-types.yaml   (copy B, edited later)
```

Then a schema can be valid in one setup and not valid in a different setup, and no tool gives an error.

| Option | Import looks like | For | Against |
|---|---|---|---|
| A copy in each namespace folder (current) | `hdmf-linkml-types` | Each folder is complete; works now | The copies can become different |
| A relative path to one copy (pairs) | `../../../fixtures/hdmf-linkml-types` | One copy; all LinkML tools find it without an import map | Correct only in one repository; each folder has a different path |
| One copy in the HDMF package | `hdmf-linkml-types`, mapped to the file in the package | One copy, with the HDMF version | Other LinkML tools must get the location |
| One copy at a public URI | `https://w3id.org/hdmf/hdmf-linkml-types` | All LinkML tools can get it | Needs question 1; needs the network or a local copy |

The `importmap` argument of `SchemaView` maps an import name to a local path (checked). Thus, we can use the last two options together: a URI in the schema, and the file in the package when HDMF loads the schema.

**How a user links it (with a w3id URI).** An extension schema imports the URI:

```yaml
imports:
  - linkml:types
  - https://w3id.org/hdmf/hdmf-linkml-types
```

Each tool gets the file in a different way (checked with LinkML 1.12.1):

| Who loads the schema | How the file is found | Network |
|---|---|---|
| HDMF (the reader) | `SchemaView(..., importmap={"https://w3id.org/hdmf/hdmf-linkml-types": <file in the hdmf package>})` | No |
| A LinkML tool with no import map (`linkml-lint`, `linkml-validate`) | It adds `.yaml` and downloads `https://w3id.org/hdmf/hdmf-linkml-types.yaml` | Yes |
| A generator with `--importmap` (`gen-pydantic`, `gen-python`, `gen-doc`) | A JSON file that maps the URI to a local copy | No |

With the import map, the range `uint32` resolves with no network. Without it, the load fails now with `HTTPError 404`, because `w3id.org/hdmf/` is not registered. `linkml-lint` and `linkml-validate` have no `--importmap` option. Thus, they need the URI to work.

**Where the redirect goes.** A w3id redirect is an `.htaccess` file in [perma-id/w3id.org](https://github.com/perma-id/w3id.org). We add it with one pull request, and we choose the target. LinkML uses this now (checked):

```
https://w3id.org/linkml/types.yaml
  -> https://linkml.github.io/linkml-model/linkml_model/model/schema/types.yaml
  -> https://linkml.io/linkml-model/linkml_model/model/schema/types.yaml   (200, text/yaml)
```

| Possible target | Example | Notes |
|---|---|---|
| A raw file in a GitHub repository | `https://raw.githubusercontent.com/hdmf-dev/hdmf/<tag>/src/hdmf/.../hdmf-linkml-types.yaml` | No hosting work. A redirect to a tag keeps each version fixed. |
| GitHub Pages | `https://hdmf-dev.github.io/hdmf-linkml/hdmf-linkml-types.yaml` | It can also send HTML docs to a browser (the `Accept` header). |
| Read the Docs | A static file in the HDMF docs | Possible, but the URLs change for each version. |

Important points:

- **The URI is the identity of the file.** The target is only where the file is now. If the file moves, we change the `.htaccess`, and the schemas do not change. Thus, schemas must use the w3id URI, not a GitHub URL.
- **Versions.** An import with no version always gets the latest file. If a later version removes a type, old schemas break. A version in the path (for example `https://w3id.org/hdmf/hdmf-linkml-types/1.0`, with a redirect to a tag) prevents this. This is the version question in question 1.
- **HDMF does not need the network.** It maps the URI to the copy in the package. Only tools outside HDMF download the file.
- **Two sources.** HDMF uses the package copy, and other tools use the redirect target. Each release must publish the two from the same commit. If not, the two copies can become different.
- **An owner.** A person or team must own the `w3id.org/hdmf/` folder and approve changes to it.

**Recommended:** One copy in the HDMF package, mapped with `importmap`. There is one copy, with the HDMF version. Later, add a URI import when question 1 is decided.

### 3. Does "no shape" mean a scalar or all shapes?

**Files:** [`pairs/07_no_shape/`](../tests/unit/linkml_tests/pairs/07_no_shape/), [`pairs/13_dataset_type_dtype/linkml/things.yaml`](../tests/unit/linkml_tests/pairs/13_dataset_type_dtype/linkml/things.yaml)

**Now:** a spec with no `shape` and no `dims` gets no `array`. Thus, in LinkML it holds one scalar. Pair: `pairs/07_no_shape/` (`linkml/` and `linkml-empty-array/`).

**The problem.** If a spec has no `shape`, the HDMF validator accepts all shapes. From `check_shape` in `src/hdmf/validate/validator.py` (checked):

```python
check_shape(None, None)    # True: a scalar is fine
check_shape(None, (2,))    # True: an array is fine too
check_shape([None], None)  # False: shape [null] requires an array
```

Thus, for an attribute with `dtype: text` and no shape, HDMF accepts `"hello"` and `["a", "b"]`. LinkML accepts only `"hello"`. This is most important for `Data`: in LinkML, a `Data` object holds a scalar, but each `VectorData` in a file is an array.

| Option | LinkML | Accepts `"hello"` | Accepts `["a", "b"]` | Notes |
|---|---|---|---|---|
| Scalar (current) | no `array` | yes | no | Most HDMF specs with no shape hold a scalar |
| Any array | `array: {}` | no | yes | `gen-pydantic` produces `AnyShapeArray[...]` (checked) |
| Either | `any_of: [{array: {}}, {range: text}]` | yes | yes | The HDMF meaning, but generators ignore the array (question 4) |

The three options give the same `Spec`: the reader changes each one to "no shape". The problem starts only when LinkML tools validate HDMF data. That is not part of this epic. Docs: [arrays](https://linkml.io/linkml/schemas/arrays.html), [any shape](https://linkml.io/linkml/schemas/arrays.html#any).

**Recommended:** Keep a scalar (no `array`) for now. It has no effect on `Spec`. Decide again when LinkML validation of HDMF data starts.

### 4. Generators ignore arrays in `any_of`

**Files:** [`pairs/04_datasets/linkml/things.yaml`](../tests/unit/linkml_tests/pairs/04_datasets/linkml/things.yaml), [`pairs/07_no_shape/README.md`](../tests/unit/linkml_tests/pairs/07_no_shape/README.md)

**Now:** an HDMFSL spec with more than one shape becomes `any_of` with one `array` for each shape. Pair: `pairs/04_datasets/` (`points`).

**The problem (checked).** A slot that accepts a 1-D array or a 2-D array:

```yaml
m:
  range: float32
  any_of:
    - array:
        dimensions: [{alias: x}]
    - array:
        dimensions: [{alias: x}, {alias: y, exact_cardinality: 3}]
```

`linkml-lint` accepts it. But `gen-pydantic` makes `m: Optional[float]`, and `gen-json-schema` makes `"type": "number"`. Thus, the two tools use `m` as one number. The reader and the writer read the LinkML schema, and the schema is correct. Thus, this does not change them. But the output of these generators (Pydantic classes, JSON Schema) rejects valid array data. Docs: [boolean constraints (`any_of`)](https://linkml.io/linkml/schemas/advanced.html#boolean-constraints), [arrays](https://linkml.io/linkml/schemas/arrays.html).

| Option | For | Against |
|---|---|---|
| Keep `any_of` (current) | The same meaning as HDMFSL | The output of LinkML generators is wrong until LinkML supports it |
| `array: {minimum_number_dimensions: 1, maximum_number_dimensions: 2}`, and the shapes in an annotation | Possibly works with generators (not tested) | LinkML does not know the sizes of each shape; the reader needs the annotation |
| Tell LinkML ([linkml/linkml](https://github.com/linkml/linkml/issues)) | Repairs it for all users | We do not control when |

We can do two options: keep `any_of`, and tell LinkML.

**Recommended:** Keep `any_of`, and tell LinkML. The LinkML schema has the HDMFSL meaning. Only the output of LinkML generators (for example Pydantic classes from `gen-pydantic`) is wrong.

`Oliver`: is there reasonable use case to use LinkML generators?

### 5. Dimension labels as written

**Files:** [`pairs/03_attributes/linkml/things.yaml`](../tests/unit/linkml_tests/pairs/03_attributes/linkml/things.yaml), [`reader.py`](../src/hdmf/spec/linkml/reader.py) (`_DIMENSION_FIELDS`)

**Now:** `alias` holds the HDMFSL label as written, for example `alias: number of rows in the matrix + 1`.

**The problem.** In LinkML, [`alias`](https://linkml.io/linkml-model/latest/docs/alias/) is a string. `linkml-lint`, `gen-pydantic`, and `gen-json-schema` accept these labels (checked). But each example in the [arrays docs](https://linkml.io/linkml/schemas/arrays.html) uses an identifier (`x`, `min_card`). A future generator can change dimensions into variable names or xarray dimension names. That generator can need identifiers. Pair: `pairs/03_attributes/` uses the second option for `rows, columns`.

| Option | Example | For | Against |
|---|---|---|---|
| As written (current) | `alias: number of rows in the matrix + 1` | No data is lost; no more fields; users see the same label | Not a valid identifier |
| Identifier and the label | `alias: number_of_rows_in_the_matrix_1`, `description: number of rows in the matrix + 1` | Safe for all generators; no data is lost | Two fields must agree; two labels can give the same identifier (`a+b` and `a-b` give `a_b`) |
| Identifier only | `alias: number_of_rows_in_the_matrix_1` | The simplest LinkML | The label is lost; the round trip breaks |

A change later is easy: the writer adds `description`, and the reader uses it if it is there.

**Recommended:** An identifier in `alias` and the label in `description`. All generators can use it, and no data is lost. The reader reads this form now (`pairs/03_attributes/`).

### 6. The reserved `name` slot

**Files:** [`pairs/01_minimal/linkml/things.yaml`](../tests/unit/linkml_tests/pairs/01_minimal/linkml/things.yaml), [`reader.py`](../src/hdmf/spec/linkml/reader.py) (`NAME_SLOT`)

**Now:** each root class has a slot named `name` (the identifier, refer to A). Thus, a type cannot also have an HDMF attribute named `name`. A valid HDMFSL example (not from a real schema):

```yaml
groups:
- data_type_def: Probe
  data_type_inc: Container
  doc: A probe.
  attributes:
  - name: name        # an HDMF attribute called "name"
    dtype: text
    doc: The manufacturer's name for the probe.
```

In LinkML, `Probe` must then have two slots named `name`. This is not possible.

**What we know (checked):** no type in HDMF Common or in NWB core (the `core/` folder of [nwb-schema](https://github.com/NeurodataWithoutBorders/nwb-schema/tree/dev/core)) has an attribute named `name`. We did not examine the published NWB extensions.

| Option | For | Against |
|---|---|---|
| Keep `name`; the writer gives an error if an attribute is named `name` (current) | Simple data; same as nwb-linkml | The writer cannot change some valid HDMF schemas |
| A different slot name, for example `hdmf_name` | No conflict | Longer names in all the data; different from nwb-linkml |
| Change the name only if necessary: the attribute becomes slot `name_`, with an annotation that keeps its real name | All schemas change | One more rule and annotation, for a case that possibly does not occur |

To find if this case occurs, examine the extensions in the [NDX catalog](https://nwb-extensions.github.io/).

**Recommended:** Keep `name`, and the writer gives an error. No known schema has an attribute named `name`. Examine the NDX catalog before the first conversion of an extension.

### 7. Annotation tag names

**Files:** [`pairs/03_attributes/linkml/things.yaml`](../tests/unit/linkml_tests/pairs/03_attributes/linkml/things.yaml), [`pairs/08_dtypes/linkml-date-or-datetime/things.yaml`](../tests/unit/linkml_tests/pairs/08_dtypes/linkml-date-or-datetime/things.yaml), [`reader.py`](../src/hdmf/spec/linkml/reader.py) (`SPEC_TYPE_TAG`)

**Now:** `spec_type` is a plain tag, for example `annotations: {spec_type: dataset}`.

**The problem.** All tools can use annotations ([annotations](https://linkml.io/linkml/schemas/annotations.html)). Thus, a different tool can use the same tag `spec_type` on the same schema. LinkML also accepts a CURIE tag, which has a prefix. The two forms pass `linkml-lint` and load in `SchemaView` (checked):

```yaml
annotations:                 annotations:
  spec_type: dataset           hdmf:spec_type: dataset   # needs the hdmf: prefix declared
```

| Option | For | Against |
|---|---|---|
| Plain `spec_type` (current) | Short and easy to read | A different tool can use the same tag |
| With a word before it, for example `hdmf_spec_type` | Clearly an HDMF tag; no prefix entry | Longer |
| CURIE, for example `hdmf:spec_type` | Has a namespace; good for linked data | Each schema must have the `hdmf:` prefix; a colon in a key is easy to type incorrectly |

A change is easy now. Each new annotation makes it more difficult. We will possibly add more annotations, for example for dtype spellings (the `dtype` annotation in `pairs/08_dtypes/`).

**Recommended:** `hdmf_spec_type`. It is clearly an HDMF tag, and it needs no prefix entry. Change it now, before we add more annotations.

### 8. `prefixes` and `default_prefix`: keep or remove

**Files:** [`pairs/02_inheritance/linkml/namespace.yaml`](../tests/unit/linkml_tests/pairs/02_inheritance/linkml/namespace.yaml), [`pairs/01_minimal/linkml/namespace.yaml`](../tests/unit/linkml_tests/pairs/01_minimal/linkml/namespace.yaml)

**Now:** each namespace schema and each file schema has these fields. The namespace schema of `pairs/02_inheritance/` has only the `linkml` prefix. The full form is:

```yaml
prefixes:
  linkml: https://w3id.org/linkml/
  pair_inheritance: https://w3id.org/hdmf/test/pairs/inheritance/
default_prefix: pair_inheritance
```

HDMFSL has no equivalent fields. HDMFSL does not give a URI to a type. The namespace name and the type name identify a type.

**What each part does.** A prefix is a short name for the start of a URI. LinkML uses it to change a CURIE (for example `linkml:types`) into a full URI ([URIs and mappings](https://linkml.io/linkml/schemas/uris-and-mappings.html)).

- `linkml: ...` changes the import `linkml:types` into a URI. Some tools need it (refer to the table).
- `pair_inheritance: ...` is the short name for the URIs of this schema.
- `default_prefix` is the start of the URI of each class and slot. If it is missing, LinkML uses the schema `id` and adds `/`.

**Results without the fields (checked with `pairs/02_inheritance/`):**

| Tool | All the fields | Only the `linkml` prefix | No fields |
|---|---|---|---|
| `LinkMLSpecReader` and the pair test | Pass | Pass | Pass |
| `SchemaView` | Loads | Loads | Loads |
| `linkml-lint` | No problems | No problems | No problems |
| `gen-pydantic`, `gen-json-schema`, `gen-owl`, `gen-shacl` | Work | Work | Work |
| `gen-python`, `gen-jsonld-context`, `gen-jsonld`, `gen-rdf`, `gen-yaml` | Work | Work | Fail: `Unknown CURIE prefix: linkml` |
| Full URI of `Thing` | `.../pairs/inheritance/things/Thing` | Same | Same |
| URI in the generated output | Short: `things:Thing` | Full: `<https://w3id.org/hdmf/test/pairs/inheritance/things/Thing>` (OWL), `things/Thing` (JSON-LD) | Same as the column to the left |

- **The `linkml` prefix is necessary** in each schema that imports `linkml:types`. Without it, the generators that use the older LinkML loader fail. `linkml-lint` does not find this problem.
- **The schema prefix and `default_prefix` are not necessary.** The URIs do not change. Only the generated output changes: it has full URIs.
- **A prefix name can have a hyphen** (`pair-inheritance`). `linkml-lint` and all the generators above accept it. Thus, `linkml-mapping.rst` does not have to change `-` to `_`.

**Why some generators fail.** LinkML 1.12.1 has two schema loaders. Each generator uses one of them (the `uses_schemaloader` setting in its source):

| Loader | Knows `linkml:` without a prefix entry? | Tools (examples) |
|---|---|---|
| `SchemaView` (newer) | Yes | The HDMF reader, `linkml-lint`, `gen-pydantic`, `gen-json-schema`, `gen-owl`, `gen-shacl`, `gen-doc`, `gen-sqla`, `gen-typescript`, `gen-erdiagram`, `gen-linkml` |
| `SchemaLoader` (older) | No | `gen-python`, `gen-jsonld-context`, `gen-jsonld`, `gen-rdf`, `gen-yaml`, `gen-shex`, `gen-graphql`, `gen-proto`, `gen-csv` |

LinkML is moving the generators to `SchemaView`, but this work is not complete. HDMF does not use these generators. Other users can use them: `gen-python` for Python classes, `gen-yaml` to merge a schema and its imports into one file, and the linked-data generators (question 1).

**When the prefixes are useful.** The reader never uses them. They are useful only for:

- **Linked-data output.** The RDF, OWL, SHACL, and JSON-LD generators use them to write short URIs. The meaning does not change.
- **CURIEs in the schema.** For example `exact_mappings: [nwb:TimeSeries]`, `class_uri`, `slot_uri`, `see_also`, a CURIE tag such as `hdmf:spec_type` (question 7), or `contributors`. The current conventions use none of these.
- **Imports by URI.** For example `hdmf_common:table`. This is possibly an option for question 2 and for imports between namespaces.

An undeclared CURIE does not cause an error (checked). With `exact_mappings: [nwb:Thing]` and no `nwb` prefix, `linkml-lint` found no problems, and `gen-owl` wrote the incorrect URI `<nwb:Thing>`. With the `nwb` prefix, it wrote `<https://w3id.org/nwb/Thing>`.

| Option | For | Against |
|---|---|---|
| Keep all the fields (current) | Same as the LinkML templates; short URIs in generated output; ready for CURIEs | More text; the prefix URI and the `id` can become different, and no tool gives an error |
| Keep only `prefixes: {linkml: https://w3id.org/linkml/}` | All tested tools work; same URIs | Full URIs in generated output; a schema that uses a CURIE later must add its prefix |
| Remove all the fields | Shortest files | The generators that use the older loader fail |

**Recommended:** Keep only the `linkml` prefix. All tested tools work, and the URIs cannot become different from the `id`.

### 9. A named dataset with attributes

**Files:** [`pairs/10_dataset_attributes/`](../tests/unit/linkml_tests/pairs/10_dataset_attributes/)

**Now:** no mapping. A named dataset in a group is a slot, and a LinkML slot cannot have its own attributes. "Out of scope" in `linkml-mapping.rst` lists only the scalar form. Pair: `pairs/10_dataset_attributes/`.

**Why it is important.** NWB uses this form very frequently. For example, `TimeSeries.data` is a named dataset with the attributes `unit`, `conversion`, `resolution`, and `offset`.

```yaml
# HDMFSL                                  # Proposed LinkML
groups:                                   Recording:
- data_type_def: Recording                  attributes:
  datasets:                                   data:
  - name: data                                  range: Recording__data
    dtype: float                                required: true
    dims: [time]                                inlined: true
    shape: [null]                               annotations: {spec_type: dataset}
    attributes:                           Recording__data:
    - name: unit                            annotations: {spec_type: dataset, nested: true}
      dtype: text                           attributes:
                                              value: {range: float, array: ..., annotations: {spec_type: value}}
                                              unit: {range: text, required: true, annotations: {spec_type: attribute}}
```

**Proposal.** The range of the slot is a *nested class*. A nested class is not an HDMF type. It describes only one named child. It has:

- The values of the dataset in a `value` slot (question 12).
- An attribute slot for each attribute, as on a type.
- No `name` slot. The slot name in the parent class is the HDMF name.

Questions for the team:

| Question | Options |
|---|---|
| How does the reader know that a class is nested? | An annotation `nested: true` (proposed); the `__` in the name; a separate schema file for nested classes |
| The name of a nested class | `<Parent>__<slot>`, as in nwb-linkml (`linkml-lint` gives the warning `standard_naming`); `<Parent><Slot>` (no warning, but it can be the same as an HDMF type name) |
| Nested classes in a nested class (a named group in a named group) | Allowed, with the name `<Parent>__<slot>__<slot>` |

**Recommended:** A nested class with the annotation `nested: true` and the name `<Parent>__<slot>`. The annotation is clear for the reader, and the name is the same as in nwb-linkml.

### 10. A named group with no type

**Files:** [`pairs/11_untyped_group/`](../tests/unit/linkml_tests/pairs/11_untyped_group/)

**Now:** no mapping. The reader gives the error "Untyped groups are not supported". Pair: `pairs/11_untyped_group/`.

**Why it is important.** `NWBFile` has many groups of this kind, for example `general`, `stimulus`, and `processing`. They can have attributes, datasets, groups, and includes.

**Proposal.** The same nested class as in question 9, with `spec_type: group`. The slot has `inlined: true`. The HDMFSL `quantity` becomes `required` on the slot, as on other slots. Thus, questions 9 and 10 use one convention.

**Recommended:** The same nested class as in question 9. One rule covers questions 9 and 10.

### 11. Fixed values and default values

**Files:** [`pairs/12_values/`](../tests/unit/linkml_tests/pairs/12_values/)

**Now:** no mapping. The reader accepts `equals_string` and `ifabsent` only on the `name` slot (for a fixed name and a default name). Pair: `pairs/12_values/`.

**Why it is important.** NWB core uses the two. For example, the attribute `conversion` of `TimeSeries.data` has `default_value: 1.0`.

| HDMFSL | Proposed LinkML | Example |
|---|---|---|
| `value` (text) | `equals_string` | `equals_string: '1.0'` |
| `value` (number) | `equals_number` | `equals_number: 3` |
| `default_value` | `ifabsent` | `ifabsent: float(1.0)`, `ifabsent: string(abc)`, `ifabsent: int(3)` |

Problems to solve:

- `ifabsent` is text with the form `<type>(<value>)`. The reader must read this text, and the writer must make it for each dtype. `linkml-lint` accepts `float(1.0)` and `float(0.0)` in the pair.
- LinkML has no `equals_*` field for a bool or for a list. HDMFSL accepts a list as a `value`. A possible form is an annotation, for example `value: [1, 2, 3]`.

**Recommended:** `equals_string`, `equals_number`, and `ifabsent`, with an annotation for a bool or a list `value`. It uses LinkML features where they exist.

### 12. `dtype` and `shape` of a dataset type

**Files:** [`pairs/13_dataset_type_dtype/`](../tests/unit/linkml_tests/pairs/13_dataset_type_dtype/), [`reader.py`](../src/hdmf/spec/linkml/reader.py) (`_CLASS_FIELDS`)

**Now:** no mapping. A class has no `range` and no `array`. Thus, the reader cannot read the `dtype`, `dims`, or `shape` of a dataset type. Pair: `pairs/13_dataset_type_dtype/`.

**Why it is important.** Many types in `hdmf-common` have a dtype, for example `ElementIdentifiers` (`dtype: int`, `shape: [null]`) and `VectorIndex`. NWB core has more.

**Proposal.** A slot named `value`, with the annotation `spec_type: value`. Its `range` is the HDMFSL dtype. Its `array` is the HDMFSL `dims` and `shape`. nwb-linkml also uses a `value` slot. A child type gets the slot from `is_a`. Thus, `SortedIdentifiers` in the pair gets the dtype and the shape of `Identifiers`, as in HDMF.

Questions for the team:

- **The slot name.** `value` is also the HDMFSL key for a fixed value (question 11), which is a different thing. A different name, for example `data`, can be the same as an HDMF attribute name or dataset name.
- **"No shape".** `Label` in the pair has a dtype and no shape. Question 3 also applies here.
- **A child type that changes the dtype or the shape** (for example, a more specific dtype). This needs `slot_usage` on `value`. It is part of "Inheritance roll-down" in "Out of scope".

**Recommended:** A `value` slot with `spec_type: value`. Child types get it from `is_a`, and nwb-linkml uses the same slot.

---

## Comparison with nwb-linkml

[nwb-linkml](https://github.com/p2p-ld/nwb-linkml) changes NWB and HDMF schemas into LinkML in one direction only, to make its Pydantic models. Thus, it can remove details that these conventions must keep. Its license is GPLv3: we use its ideas only, not its code. Its last change was on 2024-10-02. The comparison uses its generated [`hdmf-common.base.yaml`](https://github.com/p2p-ld/nwb-linkml/blob/77a852913c0ae036ca7285a3e5e5dc04fa3e8954/nwb_models/src/nwb_models/schema/linkml/hdmf_common/v1_8_0/hdmf-common.base.yaml) and [`hdmf-common.sparse.yaml`](https://github.com/p2p-ld/nwb-linkml/blob/77a852913c0ae036ca7285a3e5e5dc04fa3e8954/nwb_models/src/nwb_models/schema/linkml/hdmf_common/v1_8_0/hdmf-common.sparse.yaml) (hdmf-common 1.8.0, commit `77a8529`).

| Topic | nwb-linkml | This PR | Bears on |
|---|---|---|---|
| Group or dataset | Not recorded | `spec_type` annotation | |
| `name` slot | `identifier: true` | `identifier: true` | A |
| `SimpleMultiContainer` children | One `value` slot with `any_of` ranges, as a dictionary; the `Data` children are lost | One slot for each include, as a list | B |
| 1-D arrays (`CSRMatrix.shape`) | A `multivalued` list; the length and the label are lost | `array` with `alias` and `exact_cardinality` | |
| Dimension names | snake_case (`number_of_rows_in_the_matrix_1`) | As written | 5 |
| dtypes | One type for each spelling, no integer size limits, `utf-8` changed to `utf_8` | One type for each spelling, with size limits | |
| A dataset type's own data | `value` slot | Proposed: `value` slot | 12 |
| Schema ids | Bare names (`hdmf-common.base`) | URIs | 1 |
| dtype schema | Copied into each namespace, all with `id: nwb.language` | One shared file | 2 |
| Per-file schema names | `hdmf-common.base` | `base` | |

**File schema names.** The schemas load without the namespace name in the file schema name. nwb-linkml keeps each namespace in its own folder and uses relative paths for imports between namespaces. `SchemaView` finds a schema by its import path. In nwb-linkml, the namespace name keeps the schema ids unique. Our ids are URIs, which are already unique. The namespace name also gives unique names to generated modules. Examine this again if we put more than one namespace in one folder, or if we generate code from the schemas.

**Ideas to consider:**

1. A `value` slot for the `dtype` and `shape` of a dataset type (necessary for `VectorData`). Proposed in question 12.
2. One small mapping rule for each HDMFSL case (scalar, array, with or without attributes, …). We can test each rule separately. The pairs do this.
3. An `is_namespace` annotation, not the rule "all the imports except two".
4. HDMFSL as a LinkML schema, as nwb-linkml does in [`nwb_schema_language.yaml`](https://github.com/p2p-ld/nwb-linkml/blob/77a852913c0ae036ca7285a3e5e5dc04fa3e8954/nwb_schema_language/src/nwb_schema_language/schema/nwb_schema_language.yaml). It can validate HDMFSL files and help the planned change from `Spec`.

Do not use these, because each one breaks the `Spec` round trip: snake_case dimension names, 1-D arrays as lists, changed dtype spellings, and changes for one schema only.

---

### References

- LinkML: [tutorial](https://linkml.io/linkml/intro/tutorial.html), [slots](https://linkml.io/linkml/schemas/slots.html), [inlining](https://linkml.io/linkml/schemas/inlining.html), [arrays](https://linkml.io/linkml/schemas/arrays.html), [imports](https://linkml.io/linkml/schemas/imports.html), [URIs and mappings](https://linkml.io/linkml/schemas/uris-and-mappings.html), [annotations](https://linkml.io/linkml/schemas/annotations.html), [SchemaView](https://linkml.io/linkml/developers/schemaview.html)
- HDMFSL: [schema language description](https://hdmf-schema-language.readthedocs.io/en/latest/description.html)
- Related work: [nwb-linkml](https://github.com/p2p-ld/nwb-linkml) ([docs](https://nwb-linkml.readthedocs.io/en/latest/)), for ideas only: its license is GPLv3, and the HDMF license is BSD
- Epic #1486, issue #1487

