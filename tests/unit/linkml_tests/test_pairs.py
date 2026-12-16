"""Load each HDMFSL/LinkML pair in ``pairs/`` and check that both give the same HDMF specs.

Each directory in ``pairs/`` covers one feature. Its ``hdmf/`` folder holds the HDMFSL definition
and its ``linkml/`` folder the equivalent LinkML definition. A folder named ``linkml-<variant>/``
holds another way of writing the LinkML that is under discussion, such as ``linkml-key/`` for the
name slot as a key instead of an identifier. Every LinkML folder must give the same specs as the
HDMFSL folder, compared as JSON. A LinkML folder uses ``fixtures/hdmf-linkml-types.yaml`` unless
it has its own copy, as a variant that changes the dtype types does. See ``pairs/README.md``.
"""

import json
import os

import pytest

from hdmf.spec import NamespaceCatalog
from hdmf.spec.namespace import YAMLSpecReader

try:
    from hdmf.spec.linkml import LinkMLSpecReader

    REQUIREMENTS_INSTALLED = True
except ImportError:
    REQUIREMENTS_INSTALLED = False

pytestmark = pytest.mark.skipif(not REQUIREMENTS_INSTALLED, reason="optional LinkML module is not installed")

HERE = os.path.dirname(os.path.realpath(__file__))
PAIRS_DIR = os.path.join(HERE, "pairs")
TYPES_SCHEMA = os.path.join(HERE, "fixtures", "hdmf-linkml-types")


def linkml_folders():
    """Return (pair, LinkML folder) for each LinkML definition in pairs/."""
    ret = []
    for pair in sorted(os.listdir(PAIRS_DIR)):
        path = os.path.join(PAIRS_DIR, pair)
        if os.path.isdir(path):
            ret += [(pair, d) for d in sorted(os.listdir(path)) if d == "linkml" or d.startswith("linkml-")]
    return ret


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


@pytest.mark.parametrize("pair, variant", linkml_folders())
def test_linkml_equals_hdmfsl(pair, variant):
    hdmfsl = load(os.path.join(PAIRS_DIR, pair, "hdmf"), YAMLSpecReader(indir=os.path.join(PAIRS_DIR, pair, "hdmf")))
    folder = os.path.join(PAIRS_DIR, pair, variant)
    if os.path.exists(os.path.join(folder, "hdmf-linkml-types.yaml")):
        # the variant changes the dtype types, so SchemaView finds its own copy next to the schemas
        reader = LinkMLSpecReader()
    else:
        reader = LinkMLSpecReader(importmap={"hdmf-linkml-types": TYPES_SCHEMA})
    linkml = load(folder, reader)
    assert hdmfsl["resolved"], "the pair defines no types"
    assert to_json(linkml) == to_json(hdmfsl)


def test_every_pair_is_complete():
    """Every pair has an HDMFSL folder and a LinkML folder."""
    pairs = [p for p in os.listdir(PAIRS_DIR) if os.path.isdir(os.path.join(PAIRS_DIR, p))]
    assert pairs
    for pair in pairs:
        assert os.path.isfile(os.path.join(PAIRS_DIR, pair, "hdmf", "namespace.yaml")), pair
        assert os.path.isfile(os.path.join(PAIRS_DIR, pair, "linkml", "namespace.yaml")), pair
