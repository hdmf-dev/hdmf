"""Read HDMF specifications written in LinkML.

This module needs the optional ``linkml`` dependency group (``pip install hdmf[linkml]``). The
conventions it follows are described in the "HDMF ↔ LinkML mapping conventions" section of the
documentation.

Load a LinkML namespace through the usual namespace/catalog path by passing a
:py:class:`LinkMLSpecReader` as the ``reader``:

.. code-block:: python

    from hdmf.spec.linkml import LinkMLSpecReader

    type_map.load_namespaces("namespace.yaml", reader=LinkMLSpecReader())
"""

from .reader import LinkMLSpecReader, UnsupportedLinkMLError

__all__ = ["LinkMLSpecReader", "UnsupportedLinkMLError"]
