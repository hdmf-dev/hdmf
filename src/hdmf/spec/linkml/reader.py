"""Read LinkML schemas into HDMF specifications.

:py:class:`LinkMLSpecReader` is a :py:class:`~hdmf.spec.namespace.SpecReader`, so a LinkML namespace
loads through :py:meth:`NamespaceCatalog.load_namespaces <hdmf.spec.namespace.NamespaceCatalog.load_namespaces>`
(or :py:meth:`TypeMap.load_namespaces <hdmf.build.manager.TypeMap.load_namespaces>`) like an HDMFSL
namespace does. The reader turns the LinkML into the same namespace and spec dictionaries that
:py:class:`~hdmf.spec.namespace.YAMLSpecReader` reads from HDMFSL files, and the catalog builds the
``Spec`` objects from those as usual. The reader therefore adds nothing to ``Spec``.

The reader follows the conventions in ``docs/source/linkml-mapping.rst``. Anything it cannot map
to a ``Spec`` field raises :py:class:`UnsupportedLinkMLError` instead of being dropped.
"""

import dataclasses
import os
import re

from ..namespace import SpecReader
from ..spec import DtypeHelper
from ...utils import docval, getargs

try:
    from linkml_runtime.utils.schemaview import SchemaView
except ImportError as e:  # pragma: no cover
    raise ImportError(
        "Reading LinkML schemas requires the optional 'linkml' dependencies. "
        "Install them with: pip install 'hdmf[linkml]'"
    ) from e

__all__ = ["LinkMLSpecReader", "UnsupportedLinkMLError"]

# The annotation tag that records which HDMFSL construct a class or slot maps to. The tag name is
# an open question in the mapping conventions (a plain, prefixed, or CURIE tag), so it is kept in
# one place.
SPEC_TYPE_TAG = "spec_type"

# The namespace-level annotation holding the merged HDMFSL author and contact lists.
AUTHORS_TAG = "authors"

# The slot annotation that records which HDMFSL spelling of a date dtype a slot with range
# isodatetime was written with. HDMF treats isodatetime, datetime, and date as one dtype that
# accepts a date or a date-time, but LinkML's built-in datetime and date accept only one of the
# two. Writing them as range isodatetime (a date_or_datetime) keeps HDMF's validation, and this
# annotation keeps the spelling. Whether to adopt this is an open question in the mapping
# conventions, so the reader accepts both forms.
DTYPE_TAG = "dtype"
ISODATETIME = "isodatetime"
DATE_SPELLINGS = ("datetime", "date")

# The schema that defines the HDMFSL dtypes as LinkML types. It is recognized by its schema name,
# not by how it is imported, so it can be imported by a local name, a path, or a URI.
TYPES_SCHEMA_NAME = "hdmf-linkml-types"

# The class used as the range of a dataset or attribute with no dtype.
ANY_TYPE = "AnyType"

# The slot that holds an object's name in the HDMF hierarchy.
NAME_SLOT = "name"

CLASS_SPEC_TYPES = ("group", "dataset")
SLOT_SPEC_TYPES = ("attribute", "dataset", "group")

# The metaslots the reader maps (or that SchemaView fills in itself) on each kind of LinkML
# element. Any other metaslot that has a value is something the reader would drop, so it raises an
# error instead.
_LOADER_FIELDS = {"from_schema", "source_file", "source_file_date", "source_file_size",
                  "generation_date", "metamodel_version", "owner", "domain_of", "imported_from"}
_NAMESPACE_SCHEMA_FIELDS = {"id", "name", "version", "title", "description", "imports", "prefixes",
                            "default_prefix", "annotations"} | _LOADER_FIELDS
_FILE_SCHEMA_FIELDS = {"id", "name", "version", "title", "description", "imports", "prefixes",
                       "default_prefix", "classes"} | _LOADER_FIELDS
_CLASS_FIELDS = {"name", "description", "is_a", "annotations", "attributes", "slot_usage"} | _LOADER_FIELDS
_SLOT_FIELDS = {"name", "description", "range", "required", "multivalued", "inlined", "inlined_as_list",
                "annotations", "array", "any_of"} | _LOADER_FIELDS
_NAME_SLOT_FIELDS = {"name", "description", "range", "required", "identifier", "key", "equals_string",
                     "ifabsent"} | _LOADER_FIELDS
_NAME_SLOT_USAGE_FIELDS = {"name", "equals_string", "ifabsent"} | _LOADER_FIELDS
_ARRAY_FIELDS = {"dimensions"}
_DIMENSION_FIELDS = {"alias", "description", "exact_cardinality"}
_ANY_OF_FIELDS = {"array"}

_IFABSENT_STRING = re.compile(r"^string\((.*)\)$")


class UnsupportedLinkMLError(ValueError):
    """Raised when a LinkML schema uses a construct that HDMF ``Spec`` objects cannot represent."""
    pass


def snake_case(name):
    """Convert a type name to the snake_case slot name used for an unnamed include.

    For example, ``Data`` becomes ``data`` and ``CSRMatrix`` becomes ``csr_matrix``.
    """
    return re.sub(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])", "_", name).lower()


def _is_set(value):
    return value is not None and value is not False and not (hasattr(value, "__len__") and len(value) == 0)


def _set_fields(element):
    """Return the names of the metaslots of a LinkML element that have a value."""
    return {f.name for f in dataclasses.fields(element) if _is_set(getattr(element, f.name))}


def _check_fields(element, allowed, what):
    """Raise an error if a LinkML element has a value in a metaslot the reader does not map."""
    extra = _set_fields(element) - allowed
    if extra:
        raise UnsupportedLinkMLError(
            "%s uses LinkML metaslot(s) %s, which have no HDMF Spec equivalent. "
            "The reader raises an error rather than drop them." % (what, ", ".join(sorted(extra)))
        )


def _plain(value):
    """Convert a value read by linkml-runtime to built-in Python types.

    linkml-runtime returns its own subclasses of str and int (such as ``extended_str``) and
    ``JsonObj`` for structured annotation values. Spec objects hold built-in types only.
    """
    if hasattr(value, "_as_dict"):
        value = value._as_dict
    if isinstance(value, dict):
        return {_plain(k): _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    if isinstance(value, bool):
        return bool(value)
    if isinstance(value, str):
        return str(value)
    if isinstance(value, int):
        return int(value)
    return value


def _annotations(element, allowed, what):
    """Return the annotations of a LinkML element as a dict of tag to value.

    Raise an error for a tag the reader does not map.
    """
    ret = {}
    for tag, ann in (element.annotations or {}).items():
        if tag not in allowed:
            raise UnsupportedLinkMLError(
                "%s has annotation '%s', which the reader does not map to HDMF. Known annotations here: %s"
                % (what, tag, ", ".join(sorted(allowed)) or "none")
            )
        ret[tag] = _plain(ann.value)
    return ret


class LinkMLSpecReader(SpecReader):
    """Read a LinkML namespace into HDMF specifications.

    Pass an instance as the ``reader`` argument of ``load_namespaces``. ``read_namespace`` loads the
    namespace-level LinkML schema with ``SchemaView`` and returns the HDMFSL namespace dictionary
    for it. ``read_spec`` then returns the HDMFSL ``groups`` and ``datasets`` for each per-file
    schema the namespace imports.
    """

    @docval({'name': 'indir', 'type': str, 'doc': 'the path spec files are relative to', 'default': '.'},
            {'name': 'importmap', 'type': dict, 'default': None,
             'doc': ("a map from LinkML import names to file paths, passed to SchemaView. Use it to point an "
                     "import, such as hdmf-linkml-types, at a file that is not next to the importing schema.")})
    def __init__(self, **kwargs):
        indir, importmap = getargs('indir', 'importmap', kwargs)
        super().__init__(source=indir)
        self.__importmap = importmap
        self.__views = dict()  # schema source file name -> (SchemaView, per-file SchemaDefinition)

    def __load_view(self, path):
        if self.__importmap is not None:
            view = SchemaView(path, importmap=self.__importmap)
        else:
            view = SchemaView(path)
        view.imports_closure()  # loads every imported schema into view.schema_map
        return view

    def read_namespace(self, namespace_path):
        """Read the namespace-level LinkML schema at ``namespace_path``.

        :return: a list holding one HDMFSL namespace dictionary
        """
        if not os.path.isabs(namespace_path) and not os.path.exists(namespace_path):
            namespace_path = os.path.join(self.source, namespace_path)
        view = self.__load_view(namespace_path)
        schema = view.schema
        what = "Namespace schema '%s'" % schema.name
        _check_fields(schema, _NAMESPACE_SCHEMA_FIELDS, what)

        namespace = {'name': schema.name}
        if schema.description is None:
            raise UnsupportedLinkMLError("%s has no description, which HDMF requires as the namespace doc." % what)
        namespace['doc'] = schema.description
        if schema.title is not None:
            namespace['full_name'] = schema.title
        if schema.version is not None:
            namespace['version'] = schema.version
        annotations = _annotations(schema, {AUTHORS_TAG}, what)
        if AUTHORS_TAG in annotations:
            namespace.update(self.__read_authors(annotations[AUTHORS_TAG], what))

        namespace['schema'] = []
        for import_name in schema.imports:
            imported = view.schema_map[import_name]
            # linkml:types and hdmf-linkml-types define the types that the ranges use. The reader
            # uses these types (refer to _SchemaConverter). But HDMFSL has its dtypes in the language,
            # not in a schema file. Thus, these imports do not get an entry in the HDMFSL schema list.
            if import_name.startswith("linkml:") or imported.name == TYPES_SCHEMA_NAME:
                continue
            source = imported.name + ".yaml"
            entry = {'source': source}
            if imported.title is not None:
                entry['title'] = imported.title
            if imported.description is not None:
                entry['doc'] = imported.description
            namespace['schema'].append(entry)
            self.__views[source] = (view, imported)
        return [_plain(namespace)]

    @staticmethod
    def __read_authors(authors, what):
        """Split the merged ``authors`` annotation back into the HDMFSL author and contact lists."""
        if not isinstance(authors, list) or not all(isinstance(a, dict) and 'name' in a for a in authors):
            raise UnsupportedLinkMLError(
                "%s: the '%s' annotation must be a list of {name, email} objects." % (what, AUTHORS_TAG)
            )
        for a in authors:
            if set(a) - {'name', 'email'}:
                raise UnsupportedLinkMLError(
                    "%s: an '%s' entry has keys %s; only name and email are mapped."
                    % (what, AUTHORS_TAG, ", ".join(sorted(set(a) - {'name', 'email'})))
                )
        ret = {'author': [a['name'] for a in authors]}
        emails = [a.get('email') for a in authors]
        if all(e is not None for e in emails):
            ret['contact'] = emails
        elif any(e is not None for e in emails):
            # HDMFSL pairs authors and contacts by position, so a partial list cannot be represented
            raise UnsupportedLinkMLError(
                "%s: either every '%s' entry has an email or none does." % (what, AUTHORS_TAG)
            )
        return ret

    def read_spec(self, spec_path):
        """Read the per-file LinkML schema for the HDMFSL source ``spec_path`` (e.g. ``base.yaml``).

        The schema must be one that the namespace read by :py:meth:`read_namespace` imports.

        :return: a dictionary with the HDMFSL ``datasets`` and ``groups`` of the schema
        """
        if spec_path not in self.__views:
            raise ValueError(
                "LinkML schema for '%s' not found. read_spec only reads schemas imported by a namespace "
                "read with read_namespace." % spec_path
            )
        view, schema = self.__views[spec_path]
        return _plain(_SchemaConverter(view).convert_schema(schema))


class _SchemaConverter:
    """Convert the classes of one LinkML schema to HDMFSL spec dictionaries."""

    def __init__(self, view):
        self.view = view
        self.classes = view.all_classes(imports=True)
        self.types = view.all_types(imports=True)

    def convert_schema(self, schema):
        _check_fields(schema, _FILE_SCHEMA_FIELDS, "Schema '%s'" % schema.name)
        ret = {'datasets': [], 'groups': []}
        for class_def in schema.classes.values():
            spec_type = self.class_spec_type(class_def)
            ret[spec_type + 's'].append(self.convert_class(class_def, spec_type))
        if not ret['datasets'] and not ret['groups']:
            raise UnsupportedLinkMLError("Schema '%s' defines no classes." % schema.name)
        return ret

    def class_spec_type(self, class_def):
        what = "Class '%s'" % class_def.name
        spec_type = _annotations(class_def, {SPEC_TYPE_TAG}, what).get(SPEC_TYPE_TAG)
        if spec_type not in CLASS_SPEC_TYPES:
            raise UnsupportedLinkMLError(
                "%s must have a '%s' annotation of %s, not %r."
                % (what, SPEC_TYPE_TAG, " or ".join(CLASS_SPEC_TYPES), spec_type)
            )
        return spec_type

    def convert_class(self, class_def, spec_type):
        """Convert a class to the HDMFSL dictionary of the data_type_def it defines."""
        what = "Class '%s'" % class_def.name
        _check_fields(class_def, _CLASS_FIELDS, what)
        if class_def.description is None:
            raise UnsupportedLinkMLError("%s has no description, which HDMF requires as the type doc." % what)
        spec = {'data_type_def': class_def.name, 'doc': class_def.description}
        if class_def.is_a is not None:
            parent = self.classes.get(class_def.is_a)
            if parent is None:
                raise UnsupportedLinkMLError("%s has is_a '%s', which is not defined." % (what, class_def.is_a))
            if self.class_spec_type(parent) != spec_type:
                raise UnsupportedLinkMLError(
                    "%s is a %s but its is_a '%s' is not." % (what, spec_type, class_def.is_a)
                )
            spec['data_type_inc'] = class_def.is_a

        for slot_name, usage in (class_def.slot_usage or {}).items():
            if slot_name != NAME_SLOT:
                raise UnsupportedLinkMLError(
                    "%s has slot_usage for '%s'. Only slot_usage of the '%s' slot (to fix or default "
                    "the type's name) is mapped." % (what, slot_name, NAME_SLOT)
                )
            _check_fields(usage, _NAME_SLOT_USAGE_FIELDS, "%s, slot_usage of '%s'" % (what, NAME_SLOT))
            spec.update(self.name_constraints(usage))

        constructs = {'attribute': [], 'dataset': [], 'group': []}
        for slot_name, slot in (class_def.attributes or {}).items():
            slot_what = "Slot '%s' of class '%s'" % (slot_name, class_def.name)
            if slot.identifier or slot.key or slot_name == NAME_SLOT:
                spec.update(self.convert_name_slot(slot, slot_what))
                continue
            annotations = _annotations(slot, {SPEC_TYPE_TAG, DTYPE_TAG}, slot_what)
            slot_type = annotations.get(SPEC_TYPE_TAG)
            if slot_type not in SLOT_SPEC_TYPES:
                raise UnsupportedLinkMLError(
                    "%s must have a '%s' annotation of %s, not %r."
                    % (slot_what, SPEC_TYPE_TAG, ", ".join(SLOT_SPEC_TYPES), slot_type)
                )
            constructs[slot_type].append(
                self.convert_slot(slot, slot_type, slot_what, annotations.get(DTYPE_TAG))
            )

        if spec_type == 'dataset' and (constructs['dataset'] or constructs['group']):
            raise UnsupportedLinkMLError("%s is a dataset type, so it can hold only attribute slots." % what)
        if constructs['attribute']:
            spec['attributes'] = constructs['attribute']
        if constructs['dataset']:
            spec['datasets'] = constructs['dataset']
        if constructs['group']:
            spec['groups'] = constructs['group']
        return spec

    def convert_name_slot(self, slot, what):
        """Read the slot holding an object's name in the HDMF hierarchy.

        It is not an HDMF attribute, so it adds no AttributeSpec. A fixed name or default name on the
        slot becomes the ``name`` or ``default_name`` of the type.
        """
        if slot.name != NAME_SLOT:
            raise UnsupportedLinkMLError(
                "%s is an identifier or key slot. The reader only maps the '%s' slot as the object's name."
                % (what, NAME_SLOT)
            )
        if not (slot.identifier or slot.key):
            raise UnsupportedLinkMLError(
                "%s: the '%s' slot is reserved for the object's name and must be an identifier or key. "
                "An HDMF attribute called '%s' cannot be represented yet." % (what, NAME_SLOT, NAME_SLOT)
            )
        _check_fields(slot, _NAME_SLOT_FIELDS, what)
        if slot.range != "string":
            raise UnsupportedLinkMLError("%s must have range string, not %r." % (what, slot.range))
        return self.name_constraints(slot)

    @staticmethod
    def name_constraints(slot):
        ret = {}
        if slot.equals_string is not None:
            ret['name'] = slot.equals_string
        if slot.ifabsent is not None:
            match = _IFABSENT_STRING.match(slot.ifabsent)
            if match is None:
                raise UnsupportedLinkMLError(
                    "The '%s' slot has ifabsent %r; only string(<default name>) is mapped."
                    % (NAME_SLOT, slot.ifabsent)
                )
            ret['default_name'] = match.group(1)
        return ret

    def convert_slot(self, slot, slot_type, what, dtype_spelling=None):
        """Convert a slot to the HDMFSL dictionary of an attribute, dataset, or group.

        ``dtype_spelling`` is the value of the slot's ``dtype`` annotation, if it has one.
        """
        _check_fields(slot, _SLOT_FIELDS, what)
        if slot.description is None:
            raise UnsupportedLinkMLError("%s has no description, which HDMF requires as the doc." % what)
        rng = slot.range
        if rng is None:
            raise UnsupportedLinkMLError("%s has no range." % what)

        if rng in self.classes and rng != ANY_TYPE:
            if dtype_spelling is not None:
                raise UnsupportedLinkMLError(
                    "%s includes a type, so it cannot have a '%s' annotation." % (what, DTYPE_TAG)
                )
            return self.convert_include(slot, slot_type, what)

        if rng == ANY_TYPE:
            dtype = None
        elif rng in self.types and rng in DtypeHelper.valid_primary_dtypes:
            dtype = rng
        else:
            raise UnsupportedLinkMLError(
                "%s has range %r, which is neither an HDMFSL dtype defined in the schema, %s, nor a class."
                % (what, rng, ANY_TYPE)
            )
        if dtype_spelling is not None:
            if rng != ISODATETIME or dtype_spelling not in DATE_SPELLINGS:
                raise UnsupportedLinkMLError(
                    "%s has a '%s' annotation of %r with range %r. The annotation is only mapped on a "
                    "slot with range %s, with a value of %s."
                    % (what, DTYPE_TAG, dtype_spelling, rng, ISODATETIME, " or ".join(DATE_SPELLINGS))
                )
            dtype = dtype_spelling
        if slot_type == 'group':
            raise UnsupportedLinkMLError(
                "%s is a group slot with a dtype range. Untyped groups are not supported; "
                "a group slot's range must be a class." % what
            )
        if slot.inlined or slot.inlined_as_list:
            raise UnsupportedLinkMLError("%s has a dtype range, so it cannot be inlined." % what)

        spec = {'name': slot.name, 'doc': slot.description}
        if dtype is not None:
            spec['dtype'] = dtype
        spec.update(self.convert_shape(slot, what))
        if slot_type == 'attribute':
            if slot.multivalued:
                raise UnsupportedLinkMLError(
                    "%s is an attribute slot and cannot be multivalued; use an array for its shape." % what
                )
            if not slot.required:
                # an omitted LinkML required means optional; HDMFSL defaults an attribute to required
                spec['required'] = False
        else:
            spec.update(self.convert_quantity(slot))
        return spec

    def convert_include(self, slot, slot_type, what):
        """Convert a slot whose range is a class to an unnamed include (data_type_inc) of that type."""
        rng = slot.range
        included_type = self.class_spec_type(self.classes[rng])
        if slot_type != included_type:
            raise UnsupportedLinkMLError(
                "%s is a %s slot but its range '%s' is a %s type." % (what, slot_type, rng, included_type)
            )
        if slot.name != snake_case(rng):
            # the slot name of an unnamed include is derived from the type, so any other name would be
            # a name for the include, which is not mapped yet
            raise UnsupportedLinkMLError(
                "%s includes '%s' but is not named '%s'. Named includes are not supported yet."
                % (what, rng, snake_case(rng))
            )
        if _is_set(slot.array) or _is_set(slot.any_of):
            raise UnsupportedLinkMLError("%s includes a type, so it cannot have an array shape." % what)
        spec = {'data_type_inc': rng, 'doc': slot.description}
        spec.update(self.convert_quantity(slot))
        return spec

    @staticmethod
    def convert_quantity(slot):
        """Map slot required and multivalued to the HDMFSL quantity, omitting the default of 1."""
        required, multivalued = bool(slot.required), bool(slot.multivalued)
        if required and not multivalued:
            return {}
        quantity = {(False, False): '?', (False, True): '*', (True, True): '+'}[(required, multivalued)]
        return {'quantity': quantity}

    def convert_shape(self, slot, what):
        """Map a slot's array (or any_of of arrays) to HDMFSL dims and shape."""
        if _is_set(slot.any_of):
            if _is_set(slot.array):
                raise UnsupportedLinkMLError("%s has both array and any_of." % what)
            alternatives = []
            for i, expr in enumerate(slot.any_of):
                alt_what = "%s, any_of entry %d" % (what, i)
                _check_fields(expr, _ANY_OF_FIELDS, alt_what)
                dims, shape = self.convert_array(expr.array, alt_what)
                if shape is None:
                    raise UnsupportedLinkMLError("%s must give the dimensions of the array." % alt_what)
                alternatives.append((dims, shape))
            ret = {'shape': [shape for _, shape in alternatives]}
            if any(dims is not None for dims, _ in alternatives):
                if not all(dims is not None for dims, _ in alternatives):
                    raise UnsupportedLinkMLError(
                        "%s: either every any_of array names its dimensions or none does." % what
                    )
                ret['dims'] = [dims for dims, _ in alternatives]
            return ret
        if slot.array is None:
            return {}
        dims, shape = self.convert_array(slot.array, what)
        ret = {}
        if shape is not None:
            ret['shape'] = shape
        if dims is not None:
            ret['dims'] = dims
        return ret

    @staticmethod
    def convert_array(array, what):
        """Map a LinkML array expression to HDMFSL (dims, shape).

        An array with no dimensions means any shape, which HDMFSL expresses by giving no shape, so
        both are returned as None.
        """
        _check_fields(array, _ARRAY_FIELDS, "%s, array" % what)
        if not array.dimensions:
            return None, None
        dims, shape = [], []
        for i, dim in enumerate(array.dimensions):
            _check_fields(dim, _DIMENSION_FIELDS, "%s, dimension %d" % (what, i))
            # the original HDMFSL label is in the description when the alias holds an identifier-safe
            # version of it, and in the alias otherwise
            dims.append(dim.description if dim.description is not None else dim.alias)
            shape.append(dim.exact_cardinality)
        if all(d is None for d in dims):
            dims = None  # Spec fills in dim_0, dim_1, ...
        elif any(d is None for d in dims):
            raise UnsupportedLinkMLError("%s: either every dimension has an alias or none does." % what)
        return dims, shape
