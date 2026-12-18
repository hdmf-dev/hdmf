## Decisions and open questions for the LinkML mapping conventions

This comment collects the choices in these conventions that the group should confirm before the reader and writer depend on them. Each item has an example, the options with pros and cons, and links. Facts marked "checked" were run locally against the fixtures in this PR with `linkml-runtime` 1.12.1 and the `linkml` toolchain (`linkml-lint`, `gen-pydantic`, `gen-json-schema`).

There are two kinds of item:

- **Decisions for the team** (A, B): both options work for the `Spec` round trip. The choice affects what LinkML data looks like and how other LinkML tools treat it.
- **Open questions** (1–12): not decided yet. Questions 1–8 do not change the round trip for the test namespace, but each becomes harder to change once more schemas and code exist. Questions 9–12 are HDMFSL features that have no mapping yet. Each one has a pair with a proposed LinkML form in `tests/unit/linkml_tests/pairs/`.

The last section compares these conventions with [nwb-linkml](https://github.com/p2p-ld/nwb-linkml), which translates the same schemas to LinkML, and notes where it bears on the items above.

| # | Item | Changes the `Spec` round trip? | Decide before |
|---|---|---|---|
| A | `identifier` or `key` for the `name` slot | No | LinkML instance data or RDF export |
| B | Typed children as a list or a dictionary | No | LinkML instance data |
| 1 | Permanent schema URIs | No | Publishing any LinkML schema |
| 2 | Where `hdmf-linkml-types` lives | No, but affects loading | Loading more than one namespace |
| 3 | "No shape": scalar or any shape? | No | LinkML-native validation |
| 4 | Generators ignore arrays inside `any_of` | No | Using generated code |
| 5 | Verbatim dimension aliases | No | A generator that needs identifiers |
| 6 | The reserved `name` slot | Only on a collision | Converting extensions |
| 7 | Annotation tag names (`spec_type`) | No | More annotations are added |
| 8 | `prefixes` and `default_prefix`: keep or remove | No, but the `linkml` prefix affects some generators | Users run LinkML generators on the schemas |
| 9 | A named dataset with attributes | Yes: no mapping yet | Reading NWB core (`TimeSeries.data`) |
| 10 | A named group with no type | Yes: no mapping yet | Reading NWB core (`NWBFile`) |
| 11 | Fixed values and default values (`value`, `default_value`) | Yes: no mapping yet | Reading NWB core |
| 12 | `dtype` and `shape` of a dataset type | Yes: no mapping yet | Reading `hdmf-common` (`ElementIdentifiers`, `VectorData`) |

---

## Decisions for the team

### A. `identifier: true` or `key: true` for the `name` slot

**The difference:** one word in the `name` slot. Pair: `tests/unit/linkml_tests/pairs/01_minimal/` (`linkml/` and `linkml-key/`).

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

- [`identifier`](https://linkml.io/linkml-model/latest/docs/identifier/): the name is unique in **all** the data. The two `data` objects are one object. In RDF and JSON-LD, they become one node.
- [`key`](https://linkml.io/linkml-model/latest/docs/key/): the name is unique only **in its container**. This is the HDMF rule.

`linkml-validate` does not check uniqueness for either option (checked). Both options permit a dictionary of children (B) ([inlining as a dictionary](https://linkml.io/linkml/schemas/inlining.html#inlining-as-a-dictionary)). The reader gives the same `Spec` for both.

| Option | For | Against |
|---|---|---|
| `identifier: true` (current) | Same as [nwb-linkml](https://nwb-linkml.readthedocs.io/en/latest/api/nwb_linkml/adapters/dataset.html); most tools expect an identifier | Says that names are unique in all the data, which is not true in HDMF; objects with the same name become one in RDF output |
| `key: true` | The same rule as HDMF; permits a dictionary of children | Different from nwb-linkml; not frequent in LinkML examples |

### B. Typed children as a list (`inlined_as_list`) or a dictionary (`inlined`)

**The difference:** one word on each include slot. The `Spec` is the same. Only the LinkML data changes. Pair: `tests/unit/linkml_tests/pairs/05_includes/` (`linkml/` and `linkml-inlined/`).

**The schema.** A `Thing` has zero or more `Data` objects:

<table>
<tr><th>HDMFSL</th><th>LinkML: list (current)</th><th>LinkML: dictionary</th></tr>
<tr><td>

```yaml
groups:
- data_type_def: Thing
  doc: A group type.
  datasets:
  - data_type_inc: Data
    doc: Zero or more Data objects.
    quantity: '*'
datasets:
- data_type_def: Data
  doc: The root dataset type.
```

</td><td>

```yaml
Thing:
  description: A group type.
  annotations:
    spec_type: group
  attributes:
    name:
      identifier: true
      range: string
      required: true
    data:
      description: Zero or more Data objects.
      range: Data
      multivalued: true
      inlined_as_list: true
      annotations:
        spec_type: dataset
Data:
  description: The root dataset type.
  annotations:
    spec_type: dataset
  attributes:
    name:
      identifier: true
      range: string
      required: true
```

</td><td>

```yaml
Thing:
  description: A group type.
  annotations:
    spec_type: group
  attributes:
    name:
      identifier: true
      range: string
      required: true
    data:
      description: Zero or more Data objects.
      range: Data
      multivalued: true
      inlined: true
      annotations:
        spec_type: dataset
Data:
  description: The root dataset type.
  annotations:
    spec_type: dataset
  attributes:
    name:
      identifier: true
      range: string
      required: true
```

</td></tr>
</table>

**The data.** One `Thing` with two `Data` objects:

<table>
<tr><th>HDMF file</th><th>LinkML data: list</th><th>LinkML data: dictionary</th></tr>
<tr><td>

```
thing1/
  data_a
  data_b
```

</td><td>

```yaml
name: thing1
data:
  - name: data_a
  - name: data_b
```

</td><td>

```yaml
name: thing1
data:
  data_a: {}
  data_b: {}
```

</td></tr>
</table>

`linkml-validate` with the `05_includes` pair (checked):

| Data | List schema | Dictionary schema |
|---|---|---|
| List | No issues | Error |
| Dictionary | Error | No issues |
| List with two children named `data_a` | **No issues** (HDMF does not permit this) | Cannot be written: a dictionary has one entry for each name |

Docs: [inlining as a list](https://linkml.io/linkml/schemas/inlining.html#inlining-as-a-list), [inlining as a dictionary](https://linkml.io/linkml/schemas/inlining.html#inlining-as-a-dictionary).

| Option | For | Against |
|---|---|---|
| List (current) | Simple; the sequence is clear; works with or without a key | Permits two children with the same name, which HDMF does not permit; to find a child by name, a tool must read the list |
| Dictionary | The same as an HDMF group (children by name); two children with the same name are not possible | The `name` slot must be a key or an identifier (A); some formats do not keep the sequence of a dictionary |

---

## Open questions

### 1. Permanent schema URIs

**Now:** placeholders under `https://w3id.org/hdmf/test/`, e.g. `id: https://w3id.org/hdmf/test/sparse`.

**Why it matters.** LinkML derives a URI for every class and slot from the schema's default prefix ([URIs and mappings](https://linkml.io/linkml/schemas/uris-and-mappings.html)). With the current fixtures (checked):

```
CSRMatrix  -> https://w3id.org/hdmf/test/sparse/CSRMatrix
Container  -> https://w3id.org/hdmf/test/base/Container
```

These URIs end up in RDF, JSON-LD and OWL output and in anyone's data that uses them, so changing them later breaks those references. The reader doesn't use them. `w3id.org/hdmf/` is not registered today, so these URLs don't resolve.

| Option | Example | For | Against |
|---|---|---|---|
| w3id.org redirect | `https://w3id.org/hdmf/hdmf-common/sparse` | Permanent; LinkML itself uses `w3id.org/linkml/`; the redirect target can move | One-time PR to [perma-id/w3id.org](https://github.com/perma-id/w3id.org); needs an owner |
| GitHub Pages | `https://hdmf-dev.github.io/linkml/hdmf-common/sparse` | Under our control; can serve the YAML | Tied to the hosting; moving it breaks the URIs |
| Schema docs on Read the Docs | `https://hdmf-common-schema.readthedocs.io/...` | Exists already | Read the Docs URLs are versioned pages, not identifiers |

**To decide:** Do we want permanent identifiers now? Should the version be in the path (`.../hdmf-common/1.10.0/sparse`) or only in the schema's `version` field? Who owns the redirect? The doc already says this will be settled with the LinkML team; it's listed here so it isn't lost.

### 2. Where `hdmf-linkml-types` lives

**Why the import is necessary:** a LinkML range must have a definition. `hdmf-linkml-types` defines the HDMFSL dtypes (for example `uint32`) as LinkML types. HDMFSL has these dtypes in the language, not in a schema file. Thus, the reader uses these types to read each range, but it does not add this import to the HDMFSL `schema` list. The reader finds the types schema by its schema name, not by the import text. Thus, the import can be a name, a relative path, or a URI.

**Now:** each schema in `fixtures/` imports it by local name (`imports: [hdmf-linkml-types]`), which LinkML resolves as a file next to the importing schema ([local imports](https://linkml.io/linkml/schemas/imports.html#local-imports)). The test pairs in `tests/unit/linkml_tests/pairs/` import one copy with a relative path (`../../../fixtures/hdmf-linkml-types`).

**The issue.** This works for one namespace in one folder. Once several namespaces each carry their own copy, it can go wrong:

```
hdmf-common/        hdmf-linkml-types.yaml   (copy A)
ndx-my-extension/   hdmf-linkml-types.yaml   (copy B, edited later)
```

If the copies differ, a schema can validate in one setup and not another, with no error.

| Option | Import looks like | For | Against |
|---|---|---|---|
| Copy next to each namespace (current) | `hdmf-linkml-types` | Self-contained folders; works today | Copies can drift apart |
| Relative path to one copy (test pairs) | `../../../fixtures/hdmf-linkml-types` | One copy; all LinkML tools find it with no import map | Correct only in one repository; each folder has a different path |
| One copy shipped in the HDMF package | `hdmf-linkml-types`, mapped to the packaged file | One source of truth, versioned with HDMF | Non-HDMF LinkML tools need to be told where it is |
| One copy published at its URI | `https://w3id.org/hdmf/hdmf-linkml-types` | Any LinkML tool can fetch it | Depends on question 1; needs the network unless cached |

`SchemaView` takes an `importmap` argument that maps an import name to a local path (checked: present in `linkml-runtime` 1.12.1), so options 2 and 3 can be combined: a URI in the schema, the packaged file at load time.

### 3. Does "no shape" mean scalar or any shape?

**Now:** a spec without `shape`/`dims` gets no `array`, so in LinkML it holds a single scalar.

**The issue.** HDMF's validator accepts any shape when a spec has no `shape`. From `check_shape` in `src/hdmf/validate/validator.py` (checked):

```python
check_shape(None, None)    # True: a scalar is fine
check_shape(None, (2,))    # True: an array is fine too
check_shape([None], None)  # False: shape [null] requires an array
```

So for an attribute with `dtype: text` and no shape, HDMF accepts both `"hello"` and `["a", "b"]`, while LinkML validation accepts only `"hello"`. This matters most for `Data`: a plain `Data` object in LinkML would hold a scalar, though in practice every `VectorData` is an array.

| Option | LinkML | Accepts `"hello"` | Accepts `["a", "b"]` | Notes |
|---|---|---|---|---|
| Scalar (current) | no `array` | yes | no | Matches how most HDMF specs without a shape are used |
| Any array | `array: {}` | no | yes | `gen-pydantic` produces `AnyShapeArray[...]` (checked) |
| Either | `any_of: [{array: {}}, {range: text}]` | yes | yes | HDMF's exact meaning, but generators ignore the array branch (question 4) |

All three are lossless for `Spec`: the reader maps each back to "no shape". This only matters once LinkML tools validate HDMF data, which is outside this epic. Docs: [arrays](https://linkml.io/linkml/schemas/arrays.html), [any shape](https://linkml.io/linkml/schemas/arrays.html#any).

### 4. Generators ignore arrays inside `any_of`

**Now:** the doc maps HDMFSL's multiple allowed shapes to `any_of` of `array` expressions. No type in scope uses this.

**The issue (checked).** For a slot allowing a 1-D or a 2-D array:

```yaml
m:
  range: float32
  any_of:
    - array:
        dimensions: [{alias: x}]
    - array:
        dimensions: [{alias: x}, {alias: y, exact_cardinality: 3}]
```

`linkml-lint` accepts it, but `gen-pydantic` generates `m: Optional[float]` and `gen-json-schema` generates `"type": "number"`: both treat `m` as a single number. The reader and writer are unaffected, since they read the schema directly, but code generated from these schemas would reject valid data. Docs: [boolean constraints (`any_of`)](https://linkml.io/linkml/schemas/advanced.html#boolean-constraints), [arrays](https://linkml.io/linkml/schemas/arrays.html).

| Option | For | Against |
|---|---|---|
| Keep `any_of` (current) | Says exactly what HDMFSL says | Generated code is wrong until LinkML supports it |
| Widen to `array: {minimum_number_dimensions: 1, maximum_number_dimensions: 2}` and keep the alternatives in an annotation | May work with generators (not yet tested) | Loses the per-alternative sizes in LinkML terms; the reader needs the annotation |
| Report upstream to [linkml/linkml](https://github.com/linkml/linkml/issues) | Fixes it for everyone | We don't control the timeline |

These aren't exclusive: we could keep `any_of` and report upstream.

### 5. Dimension aliases copied verbatim

**Now:** `alias` holds the HDMFSL label as written, e.g. `alias: number of rows in the matrix + 1`.

**The issue.** The metamodel types [`alias`](https://linkml.io/linkml-model/latest/docs/alias/) as a plain string, and `linkml-lint`, `gen-pydantic` and `gen-json-schema` all accept these labels (checked; the generators pass them through as metadata). But every example in the [arrays docs](https://linkml.io/linkml/schemas/arrays.html) uses identifier-like names (`x`, `min_card`). A future generator that turns dimensions into variable, argument or xarray dimension names could need identifiers.

| Option | Example | For | Against |
|---|---|---|---|
| Verbatim (current) | `alias: number of rows in the matrix + 1` | Lossless with no extra fields; what users see doesn't change | Not a valid identifier |
| Identifier plus original label | `alias: number_of_rows_in_the_matrix_1`, `description: number of rows in the matrix + 1` | Safe for any generator; still lossless | Two fields to keep in sync; sanitizing can collide (`a+b` and `a-b` both become `a_b`) |
| Identifier only | `alias: number_of_rows_in_the_matrix_1` | Cleanest LinkML | Loses the label; breaks the round trip |

Switching later is mechanical: the writer adds `description`, and the reader prefers it when present.

### 6. The reserved `name` slot

**Now:** every root class has a slot called `name` (the identifier, see A), so a type can't also declare an HDMF attribute called `name`. A made-up but legal HDMFSL example:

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

In LinkML, `Probe` would need two different slots called `name`, which is impossible.

**What we know (checked):** no type in HDMF Common (all schema files) or NWB core (the `core/` folder of [nwb-schema](https://github.com/NeurodataWithoutBorders/nwb-schema/tree/dev/core)) declares an HDMF attribute named `name`. Published NWB extensions have not been checked.

| Option | For | Against |
|---|---|---|
| Keep `name`, and have the writer raise an error on a collision (current) | Natural instance data; same as nwb-linkml | A legal HDMF schema with such an attribute can't be converted |
| Always use a name that can't collide, e.g. `hdmf_name` | Never collides | Clutters every instance; differs from nwb-linkml |
| Rename only on a collision: the HDMF attribute becomes slot `name_` with an annotation recording its real name | Everything converts | One more rule and annotation for a case that may never occur |

A scan of the extensions in the [NDX catalog](https://nwb-extensions.github.io/) would settle whether this is theoretical.

### 7. Annotation tag names

**Now:** `spec_type` is a plain tag, e.g. `annotations: {spec_type: dataset}`.

**The issue.** Annotations are open to any tool ([annotations](https://linkml.io/linkml/schemas/annotations.html)), so a generic name like `spec_type` could clash with another tool's annotation on the same schema. LinkML also accepts CURIE tags, which tie the tag to a namespace. Both forms pass `linkml-lint` and load in `SchemaView` (checked):

```yaml
annotations:                 annotations:
  spec_type: dataset           hdmf:spec_type: dataset   # needs the hdmf: prefix declared
```

| Option | For | Against |
|---|---|---|
| Plain `spec_type` (current) | Short and readable | Could clash with other tools' tags |
| Prefixed, e.g. `hdmf_spec_type` | Clearly ours; no prefix declaration needed | Longer |
| CURIE, e.g. `hdmf:spec_type` | Formally namespaced; linked-data friendly | Every schema must declare the `hdmf:` prefix; colons in keys are easy to mistype |

This is cheap to change now and gets more expensive with each annotation added; more are likely (e.g. for dtype spellings or long-form `quantity`).

### 8. `prefixes` and `default_prefix`: keep or remove

**Now:** each namespace schema and each file schema has these fields. The namespace schema of the `02_inheritance` pair is an exception: it has only the `linkml` prefix. The full form is:

```yaml
prefixes:
  linkml: https://w3id.org/linkml/
  pair_inheritance: https://w3id.org/hdmf/test/pairs/inheritance/
default_prefix: pair_inheritance
```

HDMFSL has no equivalent fields. HDMFSL does not give a URI to a type. A type is identified by its namespace name and its type name.

**What each part does.** A prefix is a short name for the start of a URI. LinkML uses it to expand a CURIE (a short URI, for example `linkml:types`) to a full URI ([URIs and mappings](https://linkml.io/linkml/schemas/uris-and-mappings.html)).

- `linkml: https://w3id.org/linkml/` expands the import `linkml:types`. Some tools need it (refer to the results below).
- `pair_inheritance: ...` is the short name for the URIs of this schema.
- `default_prefix` gives the start of the URI of each class and slot in the schema. If it is missing, LinkML uses the schema `id` and adds `/`.

**What changes if they are removed (checked).** The test used the `02_inheritance` pair in four forms: all the fields, only the `linkml` prefix, no fields, and a prefix name with a hyphen.

| Tool | All the fields | Only the `linkml` prefix | No fields |
|---|---|---|---|
| `LinkMLSpecReader` and the pair test | Pass | Pass | Pass |
| `SchemaView` | Loads | Loads | Loads |
| `linkml-lint` | No problems | No problems | No problems |
| `gen-pydantic`, `gen-json-schema`, `gen-owl`, `gen-shacl` | Work | Work | Work |
| `gen-python`, `gen-jsonld-context` | Work | Work | Fail: `Unknown CURIE prefix: linkml` |
| Full URI of `Thing` | `.../pairs/inheritance/things/Thing` | Same | Same |
| URI in the generated output | Short: `things:Thing` | Full: `<https://w3id.org/hdmf/test/pairs/inheritance/things/Thing>` (OWL), `things/Thing` (JSON-LD) | Same as the column to the left |

Results:

- The `linkml` prefix is necessary in each schema that imports `linkml:types`, if users run a generator that uses the older loader (refer to "Why some generators fail" below). Each file schema must also have it, not only the namespace schema.
- The prefix of the schema and `default_prefix` are not necessary. Without them, the URIs are the same. Only the generated output changes: it has full URIs, not the short form.
- A prefix name with a hyphen (`pair-inheritance`) passes `linkml-lint` and works with all the generators above. Thus, `docs/source/linkml-mapping.rst` does not have to change `-` to `_` in a prefix name.

**Why some generators fail.** LinkML 1.12.1 has two schema loaders. Each generator uses one of them (the `uses_schemaloader` setting in the source of the generator):

| Loader | Knows `linkml:` without a prefix entry? | Tools (examples) |
|---|---|---|
| `SchemaView` (newer) | Yes | The HDMF reader, `linkml-lint`, `gen-pydantic`, `gen-json-schema`, `gen-owl`, `gen-shacl`, `gen-doc`, `gen-sqla`, `gen-typescript`, `gen-erdiagram`, `gen-linkml` |
| `SchemaLoader` (older) | No | `gen-python`, `gen-jsonld-context`, `gen-jsonld`, `gen-rdf`, `gen-yaml`, `gen-shex`, `gen-graphql`, `gen-proto`, `gen-csv` |

With no `linkml` prefix, `gen-python`, `gen-jsonld-context`, `gen-jsonld`, `gen-rdf`, and `gen-yaml` failed with `Unknown CURIE prefix: linkml` (checked). LinkML is moving the generators to `SchemaView`, but this work is not complete.

HDMF does not need these generators now. The reader and the pair tests use only `SchemaView`. Other users can need them:

- `gen-python`: Python data classes. `gen-pydantic` gives a better form and uses `SchemaView`.
- `gen-yaml`: merges a schema and its imports into one file, for example to publish one file.
- `gen-jsonld-context`, `gen-jsonld`, `gen-rdf`: linked-data output (refer to question 1).

`linkml-lint` does not find this problem. Thus, a schema without the `linkml` prefix looks valid, but it fails in approximately half of the generators.

**A risk when the fields are kept.** The schema `id` and the URI of the schema prefix contain the same text. If one changes and the other does not, the URIs of the classes and slots change, and no tool gives an error.

**When the prefixes are useful in HDMF.** The reader and the HDMF round trip never use them. They are useful only in these cases:

- **Linked-data output.** The RDF, OWL, SHACL, and JSON-LD generators use the prefixes to write short URIs. The output is easier to read, but its meaning does not change. Question 1 (permanent URIs) has more effect here than the prefixes.
- **CURIEs in the schema.** A schema that has a CURIE must declare its prefix. For example: `exact_mappings: [nwb:TimeSeries]`, `class_uri`, `slot_uri`, `see_also`, a CURIE annotation tag such as `hdmf:spec_type` (question 7), or `contributors` (each item must be a URI or a CURIE). The current conventions use none of these.
- **Imports by URI.** An import such as `hdmf_common:table` uses a prefix to find a schema at a URI. This can be an option for question 2 and for imports between namespaces.

An undeclared CURIE does not cause an error. We added `exact_mappings: [nwb:Thing]` without an `nwb` prefix. `linkml-lint` found no problems, and `gen-owl` wrote the incorrect URI `<nwb:Thing>`. With the `nwb` prefix, it wrote `<https://w3id.org/nwb/Thing>`.

| Option | For | Against |
|---|---|---|
| Keep all the fields (current) | Same as the LinkML templates and most published schemas; short URIs in generated output; ready for CURIEs | More text in each file; the prefix URI and the `id` can become different |
| Keep only `prefixes: {linkml: https://w3id.org/linkml/}` | All tested tools work; same URIs; nothing can become different from the `id` | Full URIs in generated output; a schema that later uses a CURIE must add its prefix |
| Remove all the fields | Shortest files | All the generators that use the older loader fail, for example `gen-python`, `gen-yaml`, and `gen-jsonld-context` |

**Recommendation:** keep at least the `linkml` prefix. It is one line in each file, and with it all LinkML tools work. Remove it only if the conventions state that only `SchemaView` tools are supported. The namespace schema of the `02_inheritance` pair uses this smallest form.

**To decide:** keep all the fields, or keep only the `linkml` prefix? If the team later uses CURIEs (question 7, mappings to NWB terms, or imports by URI), each schema must declare those prefixes.


### 9. A named dataset with attributes

**Now:** no mapping. A named dataset in a group is a slot, and a LinkML slot cannot have its own attributes. "Out of scope" in `linkml-mapping.rst` lists only the scalar form. Pair: `tests/unit/linkml_tests/pairs/10_dataset_attributes/`.

**Why it is important.** This form is very frequent in NWB. For example, `TimeSeries.data` is a named dataset with the attributes `unit`, `conversion`, `resolution`, and `offset`.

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

**Proposal.** The slot has a *nested class* as its range. The nested class is not an HDMF type. It only describes one named child. It has:

- The values of the dataset in a `value` slot (question 12).
- The attributes as attribute slots, the same as on a type.
- No `name` slot: the slot name in the parent class is the HDMF name.

Questions for the team:

| Question | Options |
|---|---|
| How does the reader know that a class is nested? | An annotation `nested: true` (proposed); the `__` in the name; a separate schema file for nested classes |
| The name of a nested class | `<Parent>__<slot>`, as nwb-linkml does (`linkml-lint` gives the warning `standard_naming`); `<Parent><Slot>` in CamelCase (no warning, but it can be the same as the name of an HDMF type) |
| Nested classes in a nested class (a named group in a named group) | Allowed, with the name `<Parent>__<slot>__<slot>` |

### 10. A named group with no type

**Now:** no mapping. The reader gives the error "Untyped groups are not supported". Pair: `tests/unit/linkml_tests/pairs/11_untyped_group/`.

**Why it is important.** `NWBFile` has many groups of this kind, for example `general`, `stimulus`, and `processing`. Their children can be attributes, datasets, groups, and includes.

**Proposal.** Use the same nested class as question 9, with `spec_type: group`. The slot uses `inlined: true`. The HDMFSL `quantity` of the group maps to `required` on the slot, the same as for other slots. Thus, questions 9 and 10 have one convention.

### 11. Fixed values and default values

**Now:** no mapping. The reader accepts `equals_string` and `ifabsent` only on the `name` slot, for a fixed name and a default name. Pair: `tests/unit/linkml_tests/pairs/12_values/`.

**Why it is important.** NWB core uses both. For example, `TimeSeries.data` has the attribute `conversion` with `default_value: 1.0`.

| HDMFSL | Proposed LinkML | Example |
|---|---|---|
| `value` (text) | `equals_string` | `equals_string: '1.0'` |
| `value` (number) | `equals_number` | `equals_number: 3` |
| `default_value` | `ifabsent` | `ifabsent: float(1.0)`, `ifabsent: string(abc)`, `ifabsent: int(3)` |

Problems to solve:

- `ifabsent` is text with the form `<type>(<value>)`. The reader must parse it, and the writer must make it for each dtype. The pair uses `float(1.0)` and `float(0.0)`, and `linkml-lint` accepts them.
- LinkML has no `equals_*` field for a bool value or for an array value. HDMFSL accepts a `value` that is a list. A possible form is an annotation, for example `value: [1, 2, 3]`.

### 12. `dtype` and `shape` of a dataset type

**Now:** no mapping. A class has no `range` or `array`. Thus, the reader cannot read a dataset type with its own `dtype`, `dims`, or `shape`. Pair: `tests/unit/linkml_tests/pairs/13_dataset_type_dtype/`.

**Why it is important.** Many types in `hdmf-common` have a dtype: for example `ElementIdentifiers` (`dtype: int`, `shape: [null]`) and `VectorIndex`. NWB core has more.

**Proposal.** A slot named `value` with the annotation `spec_type: value`. Its `range` is the HDMFSL dtype, and its `array` is the HDMFSL `dims` and `shape`. nwb-linkml uses a `value` slot also. A child type gets the slot from `is_a`. Thus, `SortedIdentifiers` in the pair gets the dtype and the shape of `Identifiers`, as in HDMF.

Questions for the team:

- **The slot name.** `value` is also the name of the HDMFSL key for a fixed value (question 11). The two are different things. A different name, for example `data`, can be the same as an HDMF attribute or dataset name.
- **"No shape".** `Label` in the pair has a dtype and no shape. Question 3 also applies here.
- **A child type that changes the dtype or the shape** (for example, a more specific dtype). This needs `slot_usage` on `value`. It is part of "Inheritance roll-down" in "Out of scope".

---

## Comparison with nwb-linkml

[nwb-linkml](https://github.com/p2p-ld/nwb-linkml) translates NWB and HDMF schemas to LinkML one way, to generate its own Pydantic models, so it can drop details these conventions must keep. It is GPLv3 (ideas only, no code) and was last updated on 2024-10-02. Compared here using its generated [`hdmf-common.base.yaml`](https://github.com/p2p-ld/nwb-linkml/blob/77a852913c0ae036ca7285a3e5e5dc04fa3e8954/nwb_models/src/nwb_models/schema/linkml/hdmf_common/v1_8_0/hdmf-common.base.yaml) and [`hdmf-common.sparse.yaml`](https://github.com/p2p-ld/nwb-linkml/blob/77a852913c0ae036ca7285a3e5e5dc04fa3e8954/nwb_models/src/nwb_models/schema/linkml/hdmf_common/v1_8_0/hdmf-common.sparse.yaml) (hdmf-common 1.8.0, commit `77a8529`).

| Topic | nwb-linkml | This PR | Bears on |
|---|---|---|---|
| Group or dataset | Not recorded | `spec_type` annotation | |
| `name` slot | `identifier: true` | `identifier: true` | A |
| `SimpleMultiContainer` children | One `value` slot, `any_of` ranges, stored as a dictionary; the `Data` children are dropped | One slot per include, stored as a list | B |
| 1-D arrays (`CSRMatrix.shape`) | Plain `multivalued` list; length and label lost | `array` with `alias` and `exact_cardinality` | |
| Dimension names | snake_case (`number_of_rows_in_the_matrix_1`) | Verbatim | 5 |
| dtypes | One type per spelling, no integer size limits, `utf-8` renamed `utf_8` | One type per spelling, with size limits | |
| A dataset type's own data | `value` slot | Proposed: `value` slot | 12 |
| Schema ids | Bare names (`hdmf-common.base`) | URIs | 1 |
| dtype schema | Copied into each namespace, all with `id: nwb.language` | One shared file | 2 |
| Per-file schema names | `hdmf-common.base` | `base` | |

**Per-file schema names.** The namespace prefix is not needed for loading: nwb-linkml keeps each namespace in its own folder and imports across namespaces by relative path, and `SchemaView` tracks schemas by import path. It does keep nwb-linkml's bare-name ids unique, which this PR's URI ids already are, and it gives unique generated module names. Worth revisiting if several namespaces are written into one folder or code is generated from these schemas.

**Ideas worth considering:**

1. A `value` slot for a dataset type's own `dtype` and `shape` (needed for `VectorData`).
2. One small mapping rule per HDMFSL case (scalar, array, with or without attributes, …), each testable on its own.
3. An `is_namespace` annotation instead of the "every import except two" rule.
4. HDMFSL modelled in LinkML, as nwb-linkml does in [`nwb_schema_language.yaml`](https://github.com/p2p-ld/nwb-linkml/blob/77a852913c0ae036ca7285a3e5e5dc04fa3e8954/nwb_schema_language/src/nwb_schema_language/schema/nwb_schema_language.yaml): could validate HDMFSL files and help the planned move off `Spec`.

Not worth adopting, since each breaks the exact `Spec` round trip: snake_case dimension names, 1-D arrays as lists, renamed dtype spellings, and schema-specific patches.

---

### References

- LinkML: [tutorial](https://linkml.io/linkml/intro/tutorial.html), [slots](https://linkml.io/linkml/schemas/slots.html), [inlining](https://linkml.io/linkml/schemas/inlining.html), [arrays](https://linkml.io/linkml/schemas/arrays.html), [imports](https://linkml.io/linkml/schemas/imports.html), [URIs and mappings](https://linkml.io/linkml/schemas/uris-and-mappings.html), [annotations](https://linkml.io/linkml/schemas/annotations.html), [SchemaView](https://linkml.io/linkml/developers/schemaview.html)
- HDMFSL: [schema language description](https://hdmf-schema-language.readthedocs.io/en/latest/description.html)
- Prior art: [nwb-linkml](https://github.com/p2p-ld/nwb-linkml) ([docs](https://nwb-linkml.readthedocs.io/en/latest/)), for ideas only: it is GPLv3 and HDMF is BSD
- Epic #1486, issue #1487

