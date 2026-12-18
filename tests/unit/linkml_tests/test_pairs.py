"""Load each HDMFSL and LinkML pair in ``pairs/``, and make sure that they give the same HDMF specs.

Each directory in ``pairs/`` shows one feature. ``hdmf/`` has the HDMFSL form. ``linkml/`` has the
equivalent LinkML form. ``linkml-<variant>/`` has a different LinkML form for a team decision. Each
LinkML folder must give the same specs as ``hdmf/``, compared as JSON.

The test also compares the LinkML fixtures in ``fixtures/`` with ``base.yaml`` and ``sparse.yaml``
of the hdmf-common schema in HDMF, as the case ``fixtures``.

A LinkML folder with a ``PROPOSED`` file has a proposed form that the reader does not read yet. The
test expects ``UnsupportedLinkMLError``. When the reader reads the form, the test fails until you
remove the ``PROPOSED`` file. Refer to ``pairs/README.md``.
"""

import json
import os

import hdmf.common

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
FIXTURES_DIR = os.path.join(HERE, "fixtures")
# The HDMFSL schema files of hdmf-common in HDMF. fixtures/hdmfsl/namespace.yaml lists two of them.
HDMF_COMMON_DIR = os.path.join(os.path.dirname(hdmf.common.__file__), "hdmf-common-schema", "common")
# The name of the case that compares the LinkML fixtures with the hdmf-common schema.
FIXTURES = "fixtures"
PROPOSED_FILE = "PROPOSED"


def linkml_folders():
    """Return (pair, LinkML folder) for the fixtures and for each LinkML definition in pairs/."""
    ret = [(FIXTURES, "linkml")]
    for pair in sorted(os.listdir(PAIRS_DIR)):
        path = os.path.join(PAIRS_DIR, pair)
        if os.path.isdir(path):
            ret += [(pair, d) for d in sorted(os.listdir(path)) if d == "linkml" or d.startswith("linkml-")]
    return ret


def linkml_folder(pair, variant):
    """Return the path of a LinkML folder."""
    return FIXTURES_DIR if pair == FIXTURES else os.path.join(PAIRS_DIR, pair, variant)


def hdmfsl_folder(pair):
    """Return (the folder of the HDMFSL namespace, the folder of its schema files)."""
    if pair == FIXTURES:
        return os.path.join(FIXTURES_DIR, "hdmfsl"), HDMF_COMMON_DIR
    folder = os.path.join(PAIRS_DIR, pair, "hdmf")
    return folder, folder


def folder_labels(pair, variant):
    """Return the names of the HDMFSL folder and the LinkML folder, for messages."""
    if pair == FIXTURES:
        return "fixtures/hdmfsl/ (sources in hdmf-common-schema/common/)", "fixtures/"
    return "hdmf/", "%s/" % variant


def proposal(pair, variant):
    """Return the text of the PROPOSED file of a LinkML folder, or None if there is no PROPOSED file."""
    path = os.path.join(linkml_folder(pair, variant), PROPOSED_FILE)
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
    """Load the namespace in a pair folder. Return it as data that can change into JSON.

    The data has the namespace, the specs of each source file as written, and the spec of each type
    after HDMF resolves the parent types. The JSON of a spec does not show its class (group or
    dataset). Thus, each resolved spec is under its class name.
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
    """Load the HDMFSL folder and one LinkML folder of a pair. Return the data of the two folders."""
    namespace_folder, source_folder = hdmfsl_folder(pair)
    hdmfsl = load(namespace_folder, YAMLSpecReader(indir=source_folder))
    linkml = load(linkml_folder(pair, variant), LinkMLSpecReader())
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
    """Load the LinkML folder with SchemaView, as LinkML reads it. Return the schema name and classes.

    SchemaView reads each import and each parent class. Thus, this finds an incorrect import or
    parent class. SchemaView does not examine a slot range. Thus, this function makes sure that
    each range is a known class, type, or enum.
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
    check_linkml_schema(linkml_folder(pair, variant))


def test_every_pair_is_complete():
    """Every pair has an HDMFSL folder and a LinkML folder."""
    pairs = [p for p in os.listdir(PAIRS_DIR) if os.path.isdir(os.path.join(PAIRS_DIR, p))]
    assert pairs
    for pair in pairs:
        assert os.path.isfile(os.path.join(PAIRS_DIR, pair, "hdmf", "namespace.yaml")), pair
        assert os.path.isfile(os.path.join(PAIRS_DIR, pair, "linkml", "namespace.yaml")), pair
