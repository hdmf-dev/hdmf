"""Load each HDMFSL/LinkML pair in ``pairs/`` and check that both give the same HDMF specs.

Each directory in ``pairs/`` covers one feature. Its ``hdmf/`` folder holds the HDMFSL definition
and its ``linkml/`` folder the equivalent LinkML definition. A folder named ``linkml-<variant>/``
holds another way of writing the LinkML that is under discussion, such as ``linkml-key/`` for the
name slot as a key instead of an identifier. Every LinkML folder must give the same specs as the
HDMFSL folder, compared as JSON. Each LinkML folder imports ``hdmf-linkml-types`` with a relative
path, so the folder loads without an import map. See ``pairs/README.md``.

A LinkML folder that has a ``PROPOSED`` file shows a proposed form that the reader does not read
yet. Its comparison is an expected failure: the reader must raise ``UnsupportedLinkMLError``. When
the reader supports the form, the test fails until you remove the ``PROPOSED`` file.
"""

import json
import os

import pytest

from hdmf.spec import NamespaceCatalog
from hdmf.spec.namespace import YAMLSpecReader

try:
    from linkml_runtime.utils.schemaview import SchemaView

    from hdmf.spec.linkml import LinkMLSpecReader, UnsupportedLinkMLError

    REQUIREMENTS_INSTALLED = True
except ImportError:
    REQUIREMENTS_INSTALLED = False

pytestmark = pytest.mark.skipif(not REQUIREMENTS_INSTALLED, reason="optional LinkML module is not installed")

HERE = os.path.dirname(os.path.realpath(__file__))
PAIRS_DIR = os.path.join(HERE, "pairs")
PROPOSED_FILE = "PROPOSED"


def linkml_folders():
    """Return (pair, LinkML folder) for each LinkML definition in pairs/."""
    ret = []
    for pair in sorted(os.listdir(PAIRS_DIR)):
        path = os.path.join(PAIRS_DIR, pair)
        if os.path.isdir(path):
            ret += [(pair, d) for d in sorted(os.listdir(path)) if d == "linkml" or d.startswith("linkml-")]
    return ret


def proposal(pair, variant):
    """Return the text of the PROPOSED file of a LinkML folder, or None if the folder has no such file."""
    path = os.path.join(PAIRS_DIR, pair, variant, PROPOSED_FILE)
    if not os.path.isfile(path):
        return None
    with open(path) as f:
        return f.read().strip()


def comparison_params():
    """Return a pytest param for each LinkML folder. A proposed folder is an expected failure."""
    params = []
    for pair, variant in linkml_folders():
        reason = proposal(pair, variant)
        marks = []
        if reason is not None and REQUIREMENTS_INSTALLED:
            marks = [pytest.mark.xfail(raises=UnsupportedLinkMLError, strict=True, reason=reason)]
        params.append(pytest.param(pair, variant, marks=marks, id="%s-%s" % (pair, variant)))
    return params


def load(folder, reader):
    """Load the namespace in a pair folder and return it as JSON-ready data.

    The data holds the namespace, each source file's specs as written, and each type's spec with
    inheritance resolved. A spec's class (group or dataset) is not part of its JSON, so the
    resolved specs are listed under the class name.
    """
    catalog = NamespaceCatalog()
    (name,) = catalog.load_namespaces(os.path.join(folder, "namespace.yaml"), reader=reader)
    namespace = catalog.get_namespace(name)
    sources = {}
    for source in namespace.get_source_files():
        specs = catalog.get_spec_source_dict(source)
        sources[source] = {key: specs[key] for key in ("groups", "datasets") if key in specs}
    resolved = {t: {type(catalog.get_spec(name, t)).__name__: catalog.get_spec(name, t)}
                for t in namespace.get_registered_types()}
    return {"namespace": namespace, "sources": sources, "resolved": resolved}


def to_json(data):
    return json.dumps(data, indent=2, sort_keys=True)


def load_pair(pair, variant):
    """Load the HDMFSL folder and one LinkML folder of a pair. Return the two JSON-ready results."""
    hdmf_folder = os.path.join(PAIRS_DIR, pair, "hdmf")
    hdmfsl = load(hdmf_folder, YAMLSpecReader(indir=hdmf_folder))
    linkml = load(os.path.join(PAIRS_DIR, pair, variant), LinkMLSpecReader())
    return hdmfsl, linkml


def compared_items(hdmfsl, linkml):
    """Return (label, HDMFSL JSON, LinkML JSON) for each item that the test compares.

    The items are the namespace, the specs of each source file before HDMF resolves the parent
    types, and the spec of each type after HDMF resolves the parent types. If one side does not
    have an item, its JSON is null.
    """
    items = [("namespace", to_json(hdmfsl["namespace"]), to_json(linkml["namespace"]))]
    for key, what in (("sources", "specs as written"), ("resolved", "spec with parent types resolved")):
        for name in sorted(set(hdmfsl[key]) | set(linkml[key])):
            items.append(("%s (%s)" % (name, what), to_json(hdmfsl[key].get(name)), to_json(linkml[key].get(name))))
    return items


@pytest.mark.parametrize("pair, variant", comparison_params())
def test_linkml_equals_hdmfsl(pair, variant):
    hdmfsl, linkml = load_pair(pair, variant)
    assert hdmfsl["resolved"], "the pair defines no types"
    for label, hdmfsl_json, linkml_json in compared_items(hdmfsl, linkml):
        assert linkml_json == hdmfsl_json, label


def check_linkml_schema(folder):
    """Load the LinkML folder with SchemaView, as LinkML itself reads it. Return the classes.

    SchemaView reads each import and each parent class when it resolves the slots of a class.
    Thus, this finds an import or a parent class that is not correct. SchemaView does not check
    a slot range, so this makes sure that each range is a known class, type or enum.
    """
    view = SchemaView(os.path.join(folder, "namespace.yaml"))
    classes = list(view.all_classes())
    assert classes, "the schema defines no classes"
    known = set(classes) | set(view.all_types()) | set(view.all_enums())
    for c in classes:
        for slot in view.class_induced_slots(c):
            assert slot.range is None or slot.range in known, "%s.%s: unknown range %s" % (c, slot.name, slot.range)
    return view.schema.name, classes


@pytest.mark.parametrize("pair, variant", linkml_folders())
def test_linkml_schema_loads(pair, variant):
    """LinkML itself can read the LinkML folder, not only LinkMLSpecReader."""
    check_linkml_schema(os.path.join(PAIRS_DIR, pair, variant))


def test_every_pair_is_complete():
    """Every pair has an HDMFSL folder and a LinkML folder."""
    pairs = [p for p in os.listdir(PAIRS_DIR) if os.path.isdir(os.path.join(PAIRS_DIR, p))]
    assert pairs
    for pair in pairs:
        assert os.path.isfile(os.path.join(PAIRS_DIR, pair, "hdmf", "namespace.yaml")), pair
        assert os.path.isfile(os.path.join(PAIRS_DIR, pair, "linkml", "namespace.yaml")), pair
