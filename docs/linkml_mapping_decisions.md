## Decisions and open questions for the LinkML mapping conventions

This comment collects the choices in these conventions that the group should confirm before the reader and writer depend on them. Each item has an example, the options with pros and cons, and links. Facts marked "checked" were run locally against the fixtures in this PR with `linkml-runtime` 1.12.1 and the `linkml` toolchain (`linkml-lint`, `gen-pydantic`, `gen-json-schema`).

There are two kinds of item:

- **Decisions for the team** (A, B): both options work for the `Spec` round trip. The choice affects what LinkML data looks like and how other LinkML tools treat it.
- **Open questions** (1–7): not decided yet. None of them changes the round trip for the test namespace, but each becomes harder to change once more schemas and code exist.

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

---

## Decisions for the team

### A. `identifier: true` or `key: true` for the `name` slot

**Now:** `Data` and `Container` declare

```yaml
name:
  identifier: true
  range: string
  required: true
```

**The issue.** LinkML has two ways to mark the slot that names an object ([keys and identifiers](https://linkml.io/linkml/schemas/slots.html#keys-identifiers)):

- an [`identifier`](https://linkml.io/linkml-model/latest/docs/identifier/) is unique across **all** data;
- a [`key`](https://linkml.io/linkml-model/latest/docs/key/) is unique only **within its container**.

HDMF names behave like keys. For example, a `SimpleMultiContainer` can hold two `CSRMatrix` groups, and each one has a dataset named `data`:

```
container/
  matrix_a/  data, indices, indptr
  matrix_b/  data, indices, indptr
```

Under `identifier`, the two `data` objects claim the same global identity. This matters mainly when LinkML data is exported to RDF/JSON-LD, where an object's URI is built from its identifier, so the two would become one node.

The doc says "LinkML requires an identifier for objects that are inlined as dictionaries". The LinkML inlining docs say either works: inlining as a dictionary "is only possible if the range of the slot is a class that has a singular key (either a key slot or an identifier slot)" ([inlining as a dictionary](https://linkml.io/linkml/schemas/inlining.html#inlining-as-a-dictionary)).

| Option | For | Against |
|---|---|---|
| `identifier: true` (current) | Same as [nwb-linkml](https://nwb-linkml.readthedocs.io/en/latest/api/nwb_linkml/adapters/dataset.html); most tooling expects identifiers | Claims global uniqueness that HDMF names don't have; objects with the same name merge in RDF output |
| `key: true` | Matches HDMF semantics exactly; still allows dictionary inlining | Differs from nwb-linkml; less common in LinkML examples |

The reader is unaffected either way: it recognizes the slot by name and flag and never builds an `AttributeSpec` from it. Switching is a one-word change in `base.yaml` plus the matching assertion in `test_fixtures.py`.

### B. Typed children as a list (`inlined_as_list`) or a dictionary (`inlined`)

**Now:** multivalued includes, such as `SimpleMultiContainer.data`, use `inlined_as_list: true`.

**The issue.** This only changes the shape of LinkML *instance data*; the schema the reader sees, and so the `Spec`, is the same. The same `SimpleMultiContainer` in each form:

```yaml
# inlined_as_list: true (current)       # inlined: true
data:                                     data:
  - name: matrix_a                          matrix_a:
    indices: [...]                            indices: [...]
  - name: matrix_b                          matrix_b:
    indices: [...]                            indices: [...]
```

Docs: [inlining as a list](https://linkml.io/linkml/schemas/inlining.html#inlining-as-a-list), [inlining as a dictionary](https://linkml.io/linkml/schemas/inlining.html#inlining-as-a-dictionary).

| Option | For | Against |
|---|---|---|
| List (current) | Simple; order is explicit; works with or without a key | Allows two children with the same name, which HDMF forbids; looking up by name needs a scan |
| Dictionary | Mirrors an HDMF group (children keyed by name); duplicate names can't be expressed | Relies on the `name` slot being a key or identifier (A); dictionary order is less explicit in some serializations |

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

**Now:** each schema imports it by local name (`imports: [hdmf-linkml-types]`), which LinkML resolves as a file next to the importing schema ([local imports](https://linkml.io/linkml/schemas/imports.html#local-imports)).

**The issue.** This works for one namespace in one folder. Once several namespaces each carry their own copy, it can go wrong:

```
hdmf-common/        hdmf-linkml-types.yaml   (copy A)
ndx-my-extension/   hdmf-linkml-types.yaml   (copy B, edited later)
```

If the copies differ, a schema can validate in one setup and not another, with no error.

| Option | Import looks like | For | Against |
|---|---|---|---|
| Copy next to each namespace (current) | `hdmf-linkml-types` | Self-contained folders; works today | Copies can drift apart |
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
| A dataset type's own data | `value` slot | Not defined yet | |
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

