.. _linkml_mapping:

=================================
HDMF ↔ LinkML mapping conventions
=================================

These conventions cover the constructs in ``base.yaml`` (``Data``, ``Container``,
``SimpleMultiContainer``) and ``sparse.yaml`` (``CSRMatrix``), in a small test namespace. This
is **not** a complete mapping of HDMFSL. "Out of scope" at the end lists the constructs that
are not covered.

The LinkML files for the test namespace are in ``tests/unit/linkml_tests/fixtures/``. The
reader and the writer are tested with these files. ``tests/unit/linkml_tests/test_fixtures.py``
makes sure that they load in the ``SchemaView`` of ``linkml-runtime``, and that they cover each
field of the ``Spec`` objects that HDMF loads from the HDMFSL files. The pairs in
``tests/unit/linkml_tests/pairs/`` show each convention in a small HDMFSL and LinkML example.

Goal and principles
-------------------

The goal is a LinkML form of the HDMF Schema Language (HDMFSL). HDMF must read the LinkML into
its ``Spec`` objects (``GroupSpec``, ``DatasetSpec``, ``AttributeSpec``) and write these
``Spec`` objects back to LinkML.

1. **The Spec round trip is the contract.** The ``Spec`` from the LinkML must be equal to the
   ``Spec`` that HDMF loads from the HDMFSL. The LinkML must keep each ``Spec`` field
   (``name``, ``doc``, ``dtype``, ``dims``, ``shape``, ``required``, ``quantity``,
   ``data_type_def`` / ``data_type_inc``, and the children).

   ``Spec`` is a ``dict``, so the comparison uses only the keys that are in the ``Spec``. Thus,
   the reader must obey these rules:

   - **Do not write a default.** HDMF does not keep a field that has its default value. An
     ``AttributeSpec`` with the default ``required`` has no ``required`` key. A dataset or a
     subgroup with ``quantity`` ``1`` has no ``quantity`` key. If the reader writes the default,
     the two ``Spec`` objects are not equal.
   - **Keep the sequence of each list.** ``attributes``, ``datasets``, and ``groups`` are lists,
     so their sequence is part of the comparison. LinkML keeps the three kinds in one
     ``attributes`` block. Thus, the reader puts the slots into three lists by ``spec_type``, and
     keeps the sequence in each list. Write the slots in the HDMFSL sequence (attributes, then
     datasets, then groups).
   - **dims and shape are lists.** If a spec gives only ``dims``, ``Spec`` adds ``shape`` as
     ``[None, ...]``. If a spec gives only ``shape``, ``Spec`` adds ``dims`` as
     ``['dim_0', ...]``. These are lists, as the values from the reader are. Thus, the two
     ``Spec`` objects are equal.
2. **Annotations keep the HDMFSL information.** LinkML changes groups, datasets, and attributes
   into classes and slots. HDMF must know which was which. A small set of annotations gives this
   information. The reader does not guess it.
3. **Use LinkML features first, and do not lose data.** Use LinkML features (``is_a``, the arrays
   metamodel, ``required`` / ``multivalued``) where they fit. If LinkML has no feature for an
   HDMFSL field, keep the field in an annotation. The reader does not ignore a field that it
   needs.
4. **No LinkML features that Spec cannot show.** LinkML features with no HDMFSL equivalent are
   out of scope.

Annotation vocabulary
---------------------

Annotations use the short LinkML form, for example ``spec_type: dataset``. LinkML expands it to
``{tag: spec_type, value: dataset}``.

.. list-table::
   :header-rows: 1

   * - Annotation
     - Applies to
     - Values
     - Purpose
   * - ``spec_type``
     - class
     - ``group``, ``dataset``
     - The ``Spec`` class of the ``data_type_def`` (``GroupSpec`` or ``DatasetSpec``).
   * - ``spec_type``
     - slot
     - ``attribute``, ``dataset``, ``group``
     - The ``Spec`` construct of the slot. The identifier slot does not have it, because
       ``identifier: true`` marks that slot (refer to "Naming and identity").

The "Namespace-level mapping" section gives the namespace annotations.

File and schema structure
-------------------------

HDMFSL has two levels: a ``namespace.yaml`` and the schema files that it lists. In LinkML, each
file is a ``SchemaDefinition`` with ``imports``. The LinkML files have the same layout as the
HDMFSL files:

- One LinkML schema **for each HDMFSL schema file**: ``base.yaml`` → a ``base`` schema,
  ``sparse.yaml`` → a ``sparse`` schema. Each one has the classes for the ``data_type_def``\ s
  in that file. It imports the schemas that it uses.
- One **namespace** LinkML schema, which imports the file schemas. HDMF loads this schema
  through the namespace catalog.
- One **types** schema (``hdmf-linkml-types``). It defines the HDMFSL dtypes as LinkML
  ``TypeDefinition``\ s (refer to "dtypes"). Each schema that uses a dtype imports it.

Type-level mappings
-------------------

data_type_def / data_type_inc
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

- Each ``data_type_def`` → a LinkML ``class`` with the type name.
- ``data_type_inc`` (a parent type) → ``is_a``.
- A ``spec_type`` annotation on the class tells if the type is a group or a dataset. HDMF makes
  a ``GroupSpec`` for a ``data_type_def`` in ``groups:``, and a ``DatasetSpec`` for one in
  ``datasets:``. The LinkML structure does not show this.

.. code-block:: yaml

   # Container (a group def) and Data (a dataset def), both abstract bases
   Container:
     description: An abstract data type for a group storing collections of data and metadata. Base type for all data and metadata containers.
     annotations:
       spec_type: group
   Data:
     description: An abstract data type for a dataset.
     annotations:
       spec_type: dataset

Attributes, datasets, and subgroups → slots
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Each entry in ``attributes:``, ``datasets:``, or ``groups:`` of a type becomes a slot on the
class. The slot has a ``spec_type`` annotation, which tells the reader which construct to make.
The identifier slot (``identifier: true``) is the only slot with no ``spec_type``.

- ``spec_type: attribute`` → ``AttributeSpec``
- ``spec_type: dataset`` → ``DatasetSpec``
- ``spec_type: group`` → ``GroupSpec`` (subgroup)

How the reader finds the difference between a **named** dataset or attribute and an
**include** (``data_type_inc``):

- The slot ``range`` is a **dtype**, or the ``AnyType`` class → a named dataset or attribute.
  The slot name is the HDMFSL ``name``. ``AnyType`` is a class, not a type (refer to "dtypes").
  It is the only class range that is not an include.
- The slot ``range`` is a **different class** → an include of that type (``data_type_inc``).
  Includes have no name. Thus, the slot name comes from the type name (snake_case), and the
  reader does not use it. The writer writes the entry with ``data_type_inc`` and no ``name``.
  Named includes are out of scope.

The HDMFSL ``doc`` of the entry becomes the slot ``description``, for includes and for named
entries.

A multivalued include (``quantity`` ``*`` or ``+``) uses ``inlined_as_list: true``. Thus, the
LinkML data has the children in a list.

Naming and identity (the name identifier slot)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Each HDMF object has a name in the file. HDMFSL does not declare the name: an object gets its
name where it is used. LinkML must have a slot for the name. LinkML also needs a key or an
identifier to keep children in a dictionary. A class with no ``is_a`` declares a ``name`` slot
(``identifier: true``, ``range: string``, ``required: true``). A class with an ``is_a`` gets
the slot from its parent.

.. code-block:: yaml

       name:
         description: The name of this object in the HDMF file hierarchy.
         identifier: true
         range: string
         required: true

The slot is on the root of each hierarchy (``Data`` and ``Container`` in the test namespace).
LinkML permits only one identifier for each class, and each child class gets the slot from
``is_a``. Thus, each HDMF object has an identifier, and the reader sees the slot only on the
class that declares it.

The reader does not make an ``AttributeSpec`` from the identifier slot, because the slot is the
name of the object, not an attribute. ``identifier: true`` marks the slot, so it needs no
``spec_type``. LinkML data needs the slot for inlining, and the Pydantic work will use it.

Fixed names and default names on a type
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

HDMFSL can also give a type a fixed name or a default name. These map to the identifier slot:

- A ``data_type_def`` with a fixed ``name`` → ``equals_string: <name>`` on the identifier
  slot.
- ``default_name`` (the name if the user does not give one) →
  ``ifabsent: string(<default_name>)`` on the identifier slot.

The fixtures do not use them. ``pairs/06_names/`` shows the two. A type with neither has no
name in the schema: each object gets its name where it is used.

dtypes
~~~~~~

The companion schema ``hdmf-linkml-types`` changes HDMFSL dtypes into LinkML ranges. A slot
``range`` is the HDMFSL dtype as written (``range: uint``). The reader gets the dtype from the
range name.

**Each HDMFSL dtype spelling is a separate type.** HDMFSL uses ``uint`` and ``uint32``, or
``text`` / ``utf`` / ``utf8`` / ``utf-8``, as synonyms. A ``Spec`` keeps the spelling that the
schema used. If the synonyms were one type, ``dtype: uint`` would come back as
``dtype: uint32``, and the ``Spec`` comparison would fail. Thus, each spelling is a separate
``TypeDefinition``. The ``typeof`` of a synonym is the primary dtype. The ``typeof`` of a
primary dtype is a LinkML base type, with the size and sign limits. The round trip uses the
name, never ``typeof``.

**hdmf-linkml-types uses the LinkML built-in types when they agree.** HDMFSL ``float``,
``double``, ``date``, and ``datetime`` have the same names as LinkML built-in types
(``xsd:float`` is 32 bit, ``xsd:double`` is 64 bit). Thus, ``hdmf-linkml-types`` imports
``linkml:types`` and does not define these four. A second definition would hide the built-in
types for each schema that imports it.

.. code-block:: yaml

   # in hdmf-linkml-types
   imports:
     - linkml:types
   types:
     uint32:
       typeof: integer
       minimum_value: 0
       maximum_value: 4294967295
     uint:                      # synonym of uint32; kept distinct so the spelling survives
       typeof: uint32
     float32:
       typeof: float            # float comes from linkml:types
     text:
       typeof: string
     # ... one per HDMFSL dtype string

A dataset or an attribute with **no dtype** (the ``data`` dataset of ``CSRMatrix``) →
``range: AnyType``. ``AnyType`` is a class with ``class_uri: linkml:Any``, in
``hdmf-linkml-types``. The reader changes ``range: AnyType`` to ``dtype = None``. It is a class
because LinkML uses a class for a range with no limits.

The reference dtype ``object`` is out of scope, with the other reference dtypes and the compound
dtypes. Thus, ``hdmf-linkml-types`` does not define it.

Arrays (dims / shape)
~~~~~~~~~~~~~~~~~~~~~~~

``dims`` and ``shape`` map to the LinkML arrays metamodel: an ``array`` with one ``dimensions``
entry for each axis. This is the same for attributes and datasets.

- A ``null`` shape entry → a dimension with an ``alias`` and no cardinality.
- A fixed integer shape entry → ``exact_cardinality: N``.
- More than one shape → ``any_of`` with one ``array`` for each shape. The fixtures do not use
  this. ``pairs/04_datasets/`` shows it.
- The dimension ``alias`` is the HDMFSL dimension label, as written. A LinkML ``alias`` is a
  free string, so a label such as ``number of rows, number of columns`` does not change. The
  reader makes ``dims`` from the aliases, in sequence, and ``shape`` from
  ``exact_cardinality`` (``None`` if there is no cardinality).

.. code-block:: yaml

         shape:                      # the CSRMatrix shape attribute: dims=["number of rows, number of columns"], shape=[2]
           range: uint
           required: true
           annotations:
             spec_type: attribute
           array:
             dimensions:
             - alias: number of rows, number of columns
               exact_cardinality: 2

quantity and required
~~~~~~~~~~~~~~~~~~~~~~~

- Attribute ``required`` → slot ``required``. Always write it. An HDMFSL attribute is required
  by default, but a LinkML slot is optional by default.
- Dataset or subgroup ``quantity`` → slot ``required`` and ``multivalued``:

.. list-table::
   :header-rows: 1

   * - ``quantity``
     - ``required``
     - ``multivalued``
   * - ``1`` (default)
     - true
     - —
   * - ``?``
     - —
     - —
   * - ``*``
     - —
     - true
   * - ``+``
     - true
     - true

A dash means that the key is not there. Each ``quantity`` has a different combination, so the
reader always finds the correct ``quantity``.

``quantity`` (the number of objects) is not related to the array shape (the dimensions of one
object). One required array dataset is ``required: true``, with no ``multivalued``, and an
``array``.

Namespace-level mapping
-----------------------

An HDMFSL ``namespace.yaml`` declares a namespace (name, version, and metadata) and lists its
schema files. It maps to the namespace LinkML schema:

- ``name`` → schema ``name``, and ``id`` (a URI; temporary for now).
- ``version`` → schema ``version``.
- ``doc`` → schema ``description``.
- ``full_name`` → schema ``title``.
- The ``schema:`` list (the ``source:`` files) → the ``imports`` of the file schemas, in the
  same sequence. The reader adds ``.yaml`` to each file schema name to make the ``source``
  (``base`` → ``base.yaml``). The ``title`` and ``doc`` of each entry are the ``title`` and
  ``description`` of the file schema.
- The namespace schema also imports ``linkml:types`` and ``hdmf-linkml-types``. They define the
  types of the ranges, so they are necessary. But HDMFSL has its dtypes in the language, not in a
  schema file. Thus, the reader uses these types, but it does not add these two imports to the
  ``schema:`` list. The reader finds ``hdmf-linkml-types`` by its schema name, not by the import
  text. Thus, the import can be a name, a relative path, or a URI.
- ``author`` and ``contact`` (one-to-one lists in HDMFSL) have no LinkML schema field. A LinkML
  annotation can hold structured data. Thus, one ``authors`` annotation holds a list of
  ``{name, email}`` objects, and each name stays with its email.

Imports between namespaces (for example, ``hdmf-experimental`` imports ``hdmf-common``) are out
of scope. The test namespace has no other namespaces.

A LinkML schema must have an ``id`` URI, and it uses ``prefixes`` / ``default_prefix``. The
base URI (``https://w3id.org/hdmf/...``) is temporary. We will decide the final base URI with
the LinkML team. The fixtures write a hyphen in a namespace name as ``_`` in the prefix
(``hdmf-common-test`` → ``hdmf_common_test``), but a hyphen also works. The reader gets the
namespace name from the schema ``name``, which keeps the HDMFSL spelling.

Worked example
--------------

These are the LinkML files of the test namespace, from ``tests/unit/linkml_tests/fixtures/``.
The tests load the same files, so this example always agrees with the tests.

HDMFSL dtypes → hdmf-linkml-types
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. literalinclude:: ../../tests/unit/linkml_tests/fixtures/hdmf-linkml-types.yaml
   :language: yaml

base.yaml → base LinkML schema
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. literalinclude:: ../../tests/unit/linkml_tests/fixtures/base.yaml
   :language: yaml

sparse.yaml → sparse LinkML schema
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. literalinclude:: ../../tests/unit/linkml_tests/fixtures/sparse.yaml
   :language: yaml

Test namespace.yaml → namespace LinkML schema
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. literalinclude:: ../../tests/unit/linkml_tests/fixtures/namespace.yaml
   :language: yaml

Out of scope
------------

- Datasets with special forms: a scalar with attributes, list-like datasets, and class-range
  references.
- Compound dtypes; reference dtypes, with the ``object`` dtype; links.
- The ``DynamicTable`` family (``VectorData``, ``VectorIndex``, ``DynamicTableRegion``, ragged
  arrays, and references between tables).
- Named includes (a ``data_type_inc`` entry with a fixed ``name``).
- Inheritance roll-down (HDMFSL merges the fields of a parent into its children).
- Imports between namespaces.
- LinkML features with no HDMFSL equivalent (enums, ontology URIs, rules, validation between
  fields, mixins, and abstract classes).

Decisions and open questions
----------------------------

``docs/linkml_mapping_decisions.md`` gives each item below, with examples and options. The
fixtures use the current option.

Decisions for the team (the two options give the same ``Spec``):

- **Identifier or key for the name slot.** ``identifier: true`` (current) means that a name is
  unique in all the data. HDMF names are unique only in one parent. ``key: true`` has the HDMF
  meaning.
- **Typed children as a list or a dictionary.** ``inlined_as_list: true`` (current) or
  ``inlined: true``. Only the LinkML data changes.

Open questions (these do not change the ``Spec`` of the test namespace):

- **Schema URIs.** The ``https://w3id.org/hdmf/test/...`` ids are temporary. They go into RDF,
  JSON-LD, and OWL output.
- **Location of** ``hdmf-linkml-types``. A copy in each namespace folder, one copy in the HDMF
  package (with the ``importmap`` of ``SchemaView``), one copy at a URI, or a relative path to
  one copy (the pairs).
- **"No shape".** A slot with no ``array`` holds a scalar. HDMF accepts all shapes when a spec
  has no ``shape``. LinkML validation then rejects arrays that HDMF accepts.
- **Generators ignore arrays in** ``any_of``. ``gen-pydantic`` and ``gen-json-schema`` make a
  scalar field for such a slot. The reader and the writer are not changed.
- **Dimension aliases.** An alias is the HDMFSL label as written. A future generator can need
  an identifier.
- **The reserved** ``name`` **slot.** A type cannot have an HDMF attribute named ``name``. No
  type in HDMF Common or NWB core has one. The published extensions are not examined.
- **Annotation tag names.** ``spec_type`` is a plain tag. A different tool can use the same tag.
- **prefixes and default_prefix.** Only the ``linkml`` prefix is necessary.

HDMFSL features with no mapping yet (proposals are in ``pairs/10_*`` to ``pairs/13_*``): a named
dataset with attributes, a named group with no type, ``value`` and ``default_value``, and the
``dtype`` and ``shape`` of a dataset type.
