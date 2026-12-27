"""Regression tests for an extension's locally defined type shadowing an import."""

import pytest
import ruamel.yaml as yaml

from hdmf.backends.hdf5 import HDF5IO
from hdmf.build import BuildManager, TypeMap
from hdmf.common import DynamicTable, MeaningsTable, get_type_map
from hdmf.utils import get_docval


def _write_namespace(tmp_path, name, schema, groups):
    writer = yaml.YAML(typ='safe')
    with (tmp_path / f'{name}.yaml').open('w') as f:
        writer.dump({'groups': groups}, f)
    namespace_path = tmp_path / f'{name}.namespace.yaml'
    with namespace_path.open('w') as f:
        writer.dump({'namespaces': [{'name': name, 'doc': name, 'version': '1.0.0', 'schema': schema}]}, f)
    return str(namespace_path)


@pytest.mark.parametrize('source_first', [False, True])
@pytest.mark.parametrize('explicit_import', [False, True])
def test_local_type_precedes_namespace_import(tmp_path, source_first, explicit_import):
    """A newly added dependency type must not replace the extension's existing type (#1596)."""
    base_path = _write_namespace(tmp_path, 'base', [{'source': 'base.yaml'}], [
        {'data_type_def': 'Base', 'doc': 'base parent'},
        {'data_type_def': 'Thing', 'data_type_inc': 'Base', 'doc': 'base Thing',
         'attributes': [{'name': 'target', 'doc': 'required', 'dtype': 'text'}]},
        {'data_type_def': 'Other', 'data_type_inc': 'Base', 'doc': 'another imported type'},
    ])
    dependency = {'namespace': 'base'}
    if explicit_import:
        dependency['data_types'] = ['Thing', 'Other']
    schema = [dependency, {'source': 'extension.yaml'}]
    if source_first:
        schema.reverse()
    extension_path = _write_namespace(tmp_path, 'extension', schema, [
        {'data_type_def': 'Thing', 'data_type_inc': 'Base', 'doc': 'local Thing',
         'attributes': [{'name': 'value', 'doc': 'local attribute', 'dtype': 'int'}]},
    ])

    type_map = TypeMap()
    type_map.load_namespaces(base_path)
    imports = type_map.load_namespaces(extension_path)
    catalog = type_map.namespace_catalog
    extension = catalog.get_namespace('extension')
    base = catalog.get_namespace('base')

    assert extension.get_spec('Thing').doc == 'local Thing'
    assert extension.catalog.get_spec_source_file('Thing') == 'extension.yaml'
    assert base.get_spec('Thing').doc == 'base Thing'
    assert base.catalog.get_spec_source_file('Thing') == 'base.yaml'
    assert set(imports['extension']['base']) == {'Base', 'Other'}
    assert catalog.get_hierarchy('extension', 'Thing') == ('Thing', 'Base')

    # Class resolution must keep the extension's original signature and the unrelated
    # imported types, rather than merely fixing the spec catalog while constructing
    # the wrong class from TypeMap's dependency mappings.
    local_cls = type_map.get_dt_container_cls('Thing', 'extension')
    base_cls = type_map.get_dt_container_cls('Thing', 'base')
    assert local_cls is not base_cls
    assert {arg['name'] for arg in get_docval(local_cls.__init__)} == {'name', 'value', 'skip_post_init'}
    assert {arg['name'] for arg in get_docval(base_cls.__init__)} == {'name', 'target', 'skip_post_init'}
    assert type_map.get_dt_container_cls('Other', 'extension') is type_map.get_dt_container_cls('Other', 'base')
    assert local_cls(name='local', value=42).value == 42
    assert base_cls(name='base', target='example').target == 'example'

    # Record the extension in an actual HDF5 file and read it through a fresh map.
    file_path = str(tmp_path / 'extension.h5')
    with HDF5IO(file_path, manager=BuildManager(type_map), mode='w') as io:
        io.write(local_cls(name='local', value=42))
    read_map = TypeMap()
    read_map.load_namespaces(base_path)
    read_map.load_namespaces(extension_path)
    with HDF5IO(file_path, manager=BuildManager(read_map), mode='r') as io:
        read_local = io.read()
        assert isinstance(read_local, read_map.get_dt_container_cls('Thing', 'extension'))
        assert read_local.value == 42


def test_local_meanings_table_inherits_registered_dynamic_table(tmp_path):
    """A parent's inherited containment slot must not recurse into its local subtype."""
    extension_path = _write_namespace(
        tmp_path,
        'legacy_extension',
        [{'namespace': 'hdmf-common'}, {'source': 'legacy_extension.yaml'}],
        [{'data_type_def': 'MeaningsTable', 'data_type_inc': 'DynamicTable', 'doc': 'legacy meanings table',
          'attributes': [{'name': 'legacy_value', 'doc': 'legacy attribute', 'dtype': 'int'}]}],
    )
    type_map = get_type_map()
    type_map.load_namespaces(extension_path)
    local_cls = type_map.get_dt_container_cls('MeaningsTable', 'legacy_extension')
    assert issubclass(local_cls, DynamicTable)
    assert local_cls is not MeaningsTable
    assert type_map.get_dt_container_cls('MeaningsTable', 'hdmf-common') is MeaningsTable
    assert 'legacy_value' in {arg['name'] for arg in get_docval(local_cls.__init__)}
    assert 'target' not in {arg['name'] for arg in get_docval(local_cls.__init__)}
