import numpy as np
from uuid import uuid4, UUID
from unittest.mock import patch, PropertyMock
import h5py
import os

from hdmf.container import AbstractContainer, Container, Data, HERDManager
from hdmf.data_utils import DataChunkIterator, DataIO
from hdmf.common.resources import HERD
from hdmf.testing import TestCase
from hdmf.utils import docval
from hdmf.common import DynamicTable, VectorData, DynamicTableRegion, SimpleMultiContainer, get_manager
from hdmf.backends.hdf5.h5tools import HDF5IO

from tests.unit.helpers.io import DoNothingIO

class Subcontainer(Container):
    pass


class ContainerWithChild(Container):
    __fields__ = ({'name': 'field1', 'child': True}, )

    @docval({'name': 'field1', 'doc': 'field1 doc', 'type': None, 'default': None})
    def __init__(self, **kwargs):
        super().__init__('test name')
        self.field1 = kwargs['field1']


class ContainerWithHERD(HERDManager, Container):
    """A test Container subclass that uses the HERDManager mixin."""

    __fields__ = (
        {'name': 'external_resources', 'child': True, 'required_name': 'external_resources'},
    )


class TestHERDManager(TestCase):

    def test_subclass_has_external_resources_field(self):
        """Test that a subclass declaring external_resources in __fields__ has it."""
        self.assertIn('external_resources', ContainerWithHERD.__fields__)

    def test_mixin_external_resources_default_none(self):
        """Test that external_resources defaults to None when not set."""
        container = ContainerWithHERD(name='test')
        self.assertIsNone(container.external_resources)

    def test_mixin_set_external_resources(self):
        """Test setting external_resources on a Container subclass with HERDManager."""
        container = ContainerWithHERD(name='test')
        er = HERD()
        container.external_resources = er
        self.assertIs(container.external_resources, er)

    def test_mixin_external_resources_is_child(self):
        """Test that external_resources is registered as a child of the container."""
        container = ContainerWithHERD(name='test')
        er = HERD()
        container.external_resources = er
        self.assertIn(er, container.children)
        self.assertIs(er.parent, container)

    def test_link_resources(self):
        """Test linking an external HERD object."""
        container = ContainerWithHERD(name='test')
        linked_herd = HERD()
        container.link_resources(linked_herd)
        self.assertIs(container.get_external_resources(linked=True), linked_herd)

    def test_get_external_resources_default(self):
        """Test get_external_resources returns the primary HERD by default."""
        container = ContainerWithHERD(name='test')
        er = HERD()
        container.external_resources = er
        self.assertIs(container.get_external_resources(), er)
        self.assertIs(container.get_external_resources(linked=False), er)

    def test_get_external_resources_linked_default_none(self):
        """Test get_external_resources(linked=True) returns None when no linked HERD is set."""
        container = ContainerWithHERD(name='test')
        self.assertIsNone(container.get_external_resources(linked=True))

    def test_link_resources_does_not_affect_primary(self):
        """Test that linking a HERD does not overwrite the primary external_resources."""
        container = ContainerWithHERD(name='test')
        primary = HERD()
        linked = HERD()
        container.external_resources = primary
        container.link_resources(linked)
        self.assertIs(container.get_external_resources(), primary)
        self.assertIs(container.get_external_resources(linked=True), linked)


class TestContainer(TestCase):

    def setUp(self):
        self.path = "test_container.h5"
        self.path2 = "test_container2.h5"

    def tearDown(self):
        if os.path.exists(self.path):
            os.remove(self.path)
        if os.path.exists(self.path2):
            os.remove(self.path2)

    def test_new(self):
        """Test that __new__ properly sets parent and other fields.
        """
        parent_obj = Container('obj1')
        child_object_id = str(uuid4())
        child_obj = Container.__new__(Container, parent=parent_obj, object_id=child_object_id,
                                      container_source="test_source")
        self.assertIs(child_obj.parent, parent_obj)
        self.assertIs(parent_obj.children[0], child_obj)
        self.assertEqual(child_obj.object_id, child_object_id)
        self.assertFalse(child_obj._in_construct_mode)
        self.assertTrue(child_obj.modified)

    def test_get_data_type(self):
        obj = Container('obj1')
        dt = obj.data_type
        self.assertEqual(dt, 'Container')

    def test_new_object_id_none(self):
        """Test that passing object_id=None to __new__ is OK and results in a non-None object ID being assigned.
        """
        parent_obj = Container('obj1')
        child_obj = Container.__new__(Container, parent=parent_obj, object_id=None)
        self.assertIsNotNone(child_obj.object_id)
        UUID(child_obj.object_id, version=4)  # raises ValueError if invalid

    def test_new_construct_mode(self):
        """Test that passing in_construct_mode to __new__ sets _in_construct_mode and _in_construct_mode can be reset.
        """
        parent_obj = Container('obj1')
        child_obj = Container.__new__(Container, parent=parent_obj, object_id=None, in_construct_mode=True)
        self.assertTrue(child_obj._in_construct_mode)
        child_obj._in_construct_mode = False
        self.assertFalse(child_obj._in_construct_mode)

    def test_init(self):
        """Test that __init__ properly sets object ID and other fields.
        """
        obj = Container('obj1')
        self.assertIsNotNone(obj.object_id)
        UUID(obj.object_id, version=4)  # raises ValueError if invalid
        self.assertFalse(obj._in_construct_mode)
        self.assertTrue(obj.modified)
        self.assertEqual(obj.children, tuple())
        self.assertIsNone(obj.parent)
        self.assertEqual(obj.name, 'obj1')
        self.assertIsNone(obj.read_io)

    def test_read_io_none(self):
        """Test that __init__ properly sets read_io to None"""
        obj = Container('obj1')
        self.assertIsNone(obj.read_io)

    def test_read_io_setter(self):
        """Test setting the read IO property"""
        obj = Container('obj1')
        # Bad value for read_io
        with self.assertRaises(TypeError):
            obj.read_io = "test"
        # Set read_io
        with HDF5IO(self.path, mode='w') as temp_io:
            obj.read_io = temp_io
            self.assertIs(obj.read_io, temp_io)
            # test that setting the read_io object to the same io object is OK
            obj.read_io = temp_io
            # Check that setting read_io to another io object fails
            with HDF5IO(self.path2, mode='w') as temp_io2:
                with self.assertRaises(ValueError):
                    obj.read_io = temp_io2

    def test_get_read_io_on_self(self):
        """Test that get_read_io works when the container is set on the container"""
        obj = Container('obj1')
        self.assertIsNone(obj.get_read_io())
        with HDF5IO(self.path, mode='w') as temp_io:
            obj.read_io = temp_io
            re_io = obj.get_read_io()
            self.assertIs(re_io, temp_io)

    def test_get_read_io_on_parent(self):
        """Test that get_read_io works when the container is set on the parent"""
        parent_obj = Container('obj1')
        child_obj = Container('obj2')
        child_obj.parent = parent_obj
        with HDF5IO(self.path, mode='w') as temp_io:
            parent_obj.read_io = temp_io
            self.assertIsNone(child_obj.read_io)
            self.assertIs(child_obj.get_read_io(), temp_io)

    def test_del_read_io(self):
        class TestContainer(AbstractContainer):
            def __init__(self):
                raise ValueError("Error")
        with self.assertRaises(ValueError):
            TestContainer()

    def test_set_parent(self):
        """Test that parent setter properly sets parent
        """
        parent_obj = Container('obj1')
        child_obj = Container('obj2')
        child_obj.parent = parent_obj
        self.assertIs(child_obj.parent, parent_obj)
        self.assertIs(parent_obj.children[0], child_obj)

    def test_set_parent_overwrite(self):
        """Test that parent setter properly blocks overwriting
        """
        parent_obj = Container('obj1')
        child_obj = Container('obj2')
        child_obj.parent = parent_obj
        self.assertIs(parent_obj.children[0], child_obj)

        another_obj = Container('obj3')
        with self.assertRaisesWith(ValueError,
                                   'Cannot reassign parent to Container: %s. Parent is already: %s.'
                                   % (repr(child_obj), repr(child_obj.parent))):
            child_obj.parent = another_obj
        self.assertIs(child_obj.parent, parent_obj)
        self.assertIs(parent_obj.children[0], child_obj)

    def test_set_parent_overwrite_proxy(self):
        """Test that parent setter properly blocks overwriting with proxy/object
        """
        child_obj = Container('obj2')
        child_obj.parent = object()

        with self.assertRaisesRegex(ValueError,
                                    r"Got None for parent of '[^/]+' - cannot overwrite Proxy with NoneType"):
            child_obj.parent = None

    def test_slash_restriction(self):
        self.assertRaises(ValueError, Container, 'bad/name')

        # check no error raised in construct mode
        child_obj = Container.__new__(Container, in_construct_mode=True)
        child_obj.__init__('bad/name')

    def test_colon_restriction(self):
        self.assertRaises(ValueError, Container, 'bad:name')

        # check no error raised in construct mode
        child_obj = Container.__new__(Container, in_construct_mode=True)
        child_obj.__init__('bad:name')

    def test_set_modified_parent(self):
        """Test that set modified properly sets parent modified
        """
        parent_obj = Container('obj1')
        child_obj = Container('obj2')
        child_obj.parent = parent_obj
        parent_obj.set_modified(False)
        child_obj.set_modified(False)
        self.assertFalse(child_obj.parent.modified)
        child_obj.set_modified()
        self.assertTrue(child_obj.parent.modified)

    def test_all_children(self):
        col1 = VectorData(
            name='Species_1',
            description='...',
            data=['Homo sapiens'],
        )
        species = DynamicTable(name='species', description='My species', columns=[col1])
        obj = species.all_objects
        self.assertEqual(sorted(list(obj.keys())), sorted([species.object_id, species.id.object_id, col1.object_id]))

    def test_parent_set_link_warning(self):
        col1 = VectorData(
            name='col1',
            description='column #1',
            data=[1, 2],
        )
        col2 = VectorData(
            name='col2',
            description='column #2',
            data=['a', 'b'],
        )

        # this table will have two rows with ids 0 and 1
        table = DynamicTable(
            name='my table',
            description='an example table',
            columns=[col1, col2],
        )

        dtr_col = DynamicTableRegion(
            name='table1_ref',
            description='references rows of earlier table',
            data=[0, 1, 0, 0],  # refers to row indices of the 'table' variable
            table=table
        )

        data_col = VectorData(
            name='col2',
            description='column #2',
            data=['a', 'a', 'a', 'b'],
        )

        table2 = DynamicTable(
            name='my_table',
            description='an example table',
            columns=[dtr_col, data_col],
        )

        with self.assertWarns(Warning):
            table2.parent=ContainerWithChild()

    def test_set_parent_exists(self):
        """Test that setting a parent a second time does nothing
        """
        parent_obj = Container('obj1')
        child_obj = Container('obj2')
        child_obj3 = Container('obj3')
        child_obj.parent = parent_obj
        child_obj.parent = parent_obj
        child_obj3.parent = parent_obj
        self.assertEqual(len(parent_obj.children), 2)
        self.assertIs(parent_obj.children[0], child_obj)
        self.assertIs(parent_obj.children[1], child_obj3)

    def test_reassign_container_source(self):
        """Test that reassign container source throws error
        """
        parent_obj = Container('obj1')
        parent_obj.container_source = 'a source'
        with self.assertRaisesWith(Exception, 'cannot reassign container_source'):
            parent_obj.container_source = 'some other source'

    def test_repr(self):
        parent_obj = Container('obj1')
        self.assertRegex(str(parent_obj), r"obj1 hdmf.container.Container at 0x\d+")

    def test_type_hierarchy(self):
        self.assertEqual(Container.type_hierarchy(), (Container, AbstractContainer, object))
        self.assertEqual(Subcontainer.type_hierarchy(), (Subcontainer, Container, AbstractContainer, object))

    def test_generate_new_id_parent(self):
        """Test that generate_new_id sets a new ID on the container and its children and sets modified on all."""
        parent_obj = Container('obj1')
        child_obj = Container('obj2')
        child_obj.parent = parent_obj
        old_parent_id = parent_obj.object_id
        old_child_id = child_obj.object_id

        parent_obj.set_modified(False)
        child_obj.set_modified(False)
        parent_obj.generate_new_id()
        self.assertNotEqual(old_parent_id, parent_obj.object_id)
        self.assertNotEqual(old_child_id, child_obj.object_id)
        self.assertTrue(parent_obj.modified)
        self.assertTrue(child_obj.modified)

    def test_generate_new_id_child(self):
        """Test that generate_new_id sets a new ID on the container and not its parent and sets modified on both."""
        parent_obj = Container('obj1')
        child_obj = Container('obj2')
        child_obj.parent = parent_obj
        old_parent_id = parent_obj.object_id
        old_child_id = child_obj.object_id

        parent_obj.set_modified(False)
        child_obj.set_modified(False)
        child_obj.generate_new_id()
        self.assertEqual(old_parent_id, parent_obj.object_id)
        self.assertNotEqual(old_child_id, child_obj.object_id)
        self.assertTrue(parent_obj.modified)
        self.assertTrue(child_obj.modified)

    def test_generate_new_id_parent_no_recurse(self):
        """Test that generate_new_id(recurse=False) sets a new ID on the container and not its children."""
        parent_obj = Container('obj1')
        child_obj = Container('obj2')
        child_obj.parent = parent_obj
        old_parent_id = parent_obj.object_id
        old_child_id = child_obj.object_id

        parent_obj.set_modified(False)
        child_obj.set_modified(False)
        parent_obj.generate_new_id(recurse=False)
        self.assertNotEqual(old_parent_id, parent_obj.object_id)
        self.assertEqual(old_child_id, child_obj.object_id)
        self.assertTrue(parent_obj.modified)
        self.assertFalse(child_obj.modified)

    def test_remove_child(self):
        """Test that removing a child removes only the child.
        """
        parent_obj = Container('obj1')
        child_obj = Container('obj2')
        child_obj3 = Container('obj3')
        child_obj.parent = parent_obj
        child_obj3.parent = parent_obj
        parent_obj._remove_child(child_obj)
        self.assertIsNone(child_obj.parent)
        self.assertTupleEqual(parent_obj.children, (child_obj3, ))
        self.assertTrue(parent_obj.modified)
        self.assertTrue(child_obj.modified)

    def test_remove_child_noncontainer(self):
        """Test that removing a non-Container child raises an error.
        """
        msg = "Cannot remove non-AbstractContainer object from children."
        with self.assertRaisesWith(ValueError, msg):
            Container('obj1')._remove_child(object())

    def test_remove_child_nonchild(self):
        """Test that removing a non-Container child raises an error.
        """
        msg = "Container 'dummy' is not a child of Container 'obj1'."
        with self.assertRaisesWith(ValueError, msg):
            Container('obj1')._remove_child(Container('dummy'))

    def test_reset_parent(self):
        """Test that removing a child removes only the child.
        """
        parent_obj = Container('obj1')
        child_obj = Container('obj2')
        child_obj3 = Container('obj3')
        child_obj.parent = parent_obj
        child_obj3.parent = parent_obj
        child_obj.reset_parent()
        self.assertIsNone(child_obj.parent)
        self.assertTupleEqual(parent_obj.children, (child_obj3, ))
        self.assertTrue(parent_obj.modified)
        self.assertTrue(child_obj.modified)

    def test_reset_parent_parent_noncontainer(self):
        """Test that resetting a parent that is not a container raises an error.
        """
        obj = Container('obj1')
        obj.parent = object()
        msg = "Cannot reset parent when parent is not an AbstractContainer: %s" % repr(obj.parent)
        with self.assertRaisesWith(ValueError, msg):
            obj.reset_parent()

    def test_reset_parent_no_parent(self):
        """Test that resetting a non-existent parent has no effect.
        """
        obj = Container('obj1')
        obj.reset_parent()
        self.assertIsNone(obj.parent)

    def test_get_ancestors(self):
        """Test that get_ancestors returns the correct ancestors.
        """
        grandparent_obj = Container('obj1')
        parent_obj = Container('obj2')
        child_obj = Container('obj3')
        parent_obj.parent = grandparent_obj
        child_obj.parent = parent_obj
        self.assertTupleEqual(grandparent_obj.get_ancestors(), tuple())
        self.assertTupleEqual(parent_obj.get_ancestors(), (grandparent_obj, ))
        self.assertTupleEqual(child_obj.get_ancestors(), (parent_obj, grandparent_obj))


class TestHTMLRepr(TestCase):

    class ContainerWithChildAndData(Container):
        __fields__ = (
            {'name': 'child', 'child': True},
            "data",
            "str"
        )

        @docval(
            {'name': 'child', 'doc': 'field1 doc', 'type': Container},
            {'name': "data", "doc": 'data', 'type': list, "default": None},
            {'name': "str", "doc": 'str', 'type': str, "default": None},

        )
        def __init__(self, **kwargs):
            super().__init__('test name')
            self.child = kwargs['child']
            self.data = kwargs['data']
            self.str = kwargs['str']

    class ContainerWithData(Container):

        __fields__ = (
            "data",
            "str"
        )

        @docval(
            {'name': "data", "doc": 'data', 'type': ('array_data', 'data'), "default": None},
            {'name': "str", "doc": 'str', 'type': str, "default": None},

        )
        def __init__(self, **kwargs):
            super().__init__('test name')
            self.data = kwargs['data']
            self.str = kwargs['str']

    def test_repr_html_(self):
        child_obj1 = Container('test child 1')
        obj1 = self.ContainerWithChildAndData(child=child_obj1, data=[1, 2, 3], str="hello")
        assert obj1._repr_html_() == (
            '\n        <style>\n            .container-fields {\n                font-family: "Open Sans", Arial, '
            'sans-serif;\n            }\n            .container-fields .field-value {\n                color: '
            '#00788E;\n            }\n            .container-fields details > summary {\n                cursor: '
            'pointer;\n                display: list-item;\n            }\n            .container-fields details > '
            'summary:hover {\n                color: #0A6EAA;\n            }\n        </style>\n        \n        '
            '<script>\n            function copyToClipboard(text) {\n                navigator.clipboard.writeText('
            'text).then(function() {\n                    console.log(\'Copied to clipboard: \' + text);\n            '
            '    }, function(err) {\n                    console.error(\'Could not copy text: \', err);\n             '
            '   });\n            }\n\n            document.addEventListener(\'DOMContentLoaded\', function() {\n      '
            '          let fieldKeys = document.querySelectorAll(\'.container-fields .field-key\');\n                '
            'fieldKeys.forEach(function(fieldKey) {\n                    fieldKey.addEventListener(\'click\', '
            'function() {\n                        let accessCode = fieldKey.getAttribute(\'title\').replace(\'Access '
            'code: \', \'\');\n                        copyToClipboard(accessCode);\n                    });\n        '
            '        });\n            });\n        </script>\n        <div class=\'container-wrap\'><div '
            'class=\'container-header\'><div class=\'xr-obj-type\'><h3>test name ('
            'ContainerWithChildAndData)</h3></div></div><details><summary style="display: list-item; margin-left: '
            '0px;" class="container-fields field-key" '
            'title=".child"><b>child <span style=\'font-weight: normal; color: #888;\'>(Container)</span></b>'
            '</summary></details><details><summary style="display: list-item; margin-left: '
            '0px;" class="container-fields field-key" title=".data"><b>data</b></summary><div style="margin-left: '
            '20px;" class="container-fields"><span class="field-key" title=".data[0]">0: </span><span '
            'class="field-value">1</span></div><div style="margin-left: 20px;" class="container-fields"><span '
            'class="field-key" title=".data[0][1]">1: </span><span class="field-value">2</span></div><div '
            'style="margin-left: 20px;" class="container-fields"><span class="field-key" title=".data[0][1][2]">2: '
            '</span><span class="field-value">3</span></div></details><div style="margin-left: 0px;" '
            'class="container-fields"><span class="field-key" title=".str">str: </span><span '
            'class="field-value">hello</span></div></div>'
        )

    def test_repr_html_array(self):
        obj = self.ContainerWithData(data=np.array([1, 2, 3, 4], dtype=np.int64), str="hello")
        expected_html_table = (
            'class="container-fields">NumPy array<br><table class="data-info"><tbody><tr><th style="text-align: '
            'left">Data type</th><td style="text-align: left">int64</td></tr><tr><th style="text-align: left">Shape'
            '</th><td style="text-align: left">(4,)</td></tr><tr><th style="text-align: left">Array size</th><td '
            'style="text-align: left">32.00 bytes</td></tr></tbody></table><br>[1 2 3 4]'
        )
        self.assertIn(expected_html_table, obj._repr_html_())

    def test_repr_html_dataio_wrapping_iterator(self):
        """A DataIO wrapping an iterator renders its dtype and maxshape and does not consume the iterator."""
        data = np.arange(12, dtype=np.int64).reshape(4, 3)
        obj = self.ContainerWithData(data=DataIO(data=DataChunkIterator(data=data, buffer_size=2)), str="hello")
        expected_html_table = (
            'class="container-fields">DataIO<br><table class="data-info"><tbody><tr><th style="text-align: '
            'left">Data type</th><td style="text-align: left">int64</td></tr><tr><th style="text-align: left">Shape'
            '</th><td style="text-align: left">(4, 3)</td></tr></tbody></table></div>'
        )
        self.assertIn(expected_html_table, obj._repr_html_())
        np.testing.assert_array_equal(np.concatenate([c.data for c in obj.data.data]), data)

    def test_repr_html_numpy_scalar_renders_inline(self):
        """Numpy scalar bool/int attributes should render inline, not as an expandable array block."""
        obj = self.ContainerWithData(data=[1, 2, 3], str="hello")
        for value in (np.int64(3), np.bool_(True)):
            html = obj._generate_field_html("field", value, 0, ".field")
            self.assertIn(f'field: </span><span class="field-value">{value.item()}</span>', html)
            self.assertNotIn("data-info", html)
            self.assertNotIn("Shape", html)

    def test_repr_html_array_large_arrays_not_displayed(self):
        obj = self.ContainerWithData(data=np.arange(200, dtype=np.int64), str="hello")
        expected_html_table = (
            'class="container-fields">NumPy array<br><table class="data-info"><tbody><tr><th style="text-align: '
            'left">Data type</th><td style="text-align: left">int64</td></tr><tr><th style="text-align: left">Shape'
            '</th><td style="text-align: left">(200,)</td></tr><tr><th style="text-align: left">Array size</th><td '
            'style="text-align: left">1.56 KiB</td></tr></tbody></table></div></details>'
        )
        self.assertIn(expected_html_table, obj._repr_html_())

    def test_repr_html_hdf5_dataset(self):
        with HDF5IO('array_data.h5', mode='w') as io:
            dataset = io._file.create_dataset(name='my_dataset', data=np.array([1, 2, 3, 4], dtype=np.int64))
            obj = self.ContainerWithData(data=dataset, str="hello")
            obj.read_io = io

            expected_html_table = (
                'class="container-fields">HDF5 dataset<br><table class="data-info"><tbody><tr><th style="text-align: '
                'left">Data type</th><td style="text-align: left">int64</td></tr><tr><th style="text-align: left">'
                'Shape</th><td style="text-align: left">(4,)</td></tr><tr><th style="text-align: left">Array size'
                '</th><td style="text-align: left">32.00 bytes</td></tr><tr><th style="text-align: left">Chunk shape'
                '</th><td style="text-align: left">None</td></tr><tr><th style="text-align: left">Compression</th><td '
                'style="text-align: left">None</td></tr><tr><th style="text-align: left">Compression opts</th><td '
                'style="text-align: left">None</td></tr><tr><th style="text-align: left">Uncompressed size (bytes)'
                '</th><td style="text-align: left">32</td></tr><tr><th style="text-align: left">Compressed size '
                '(bytes)</th><td style="text-align: left">32</td></tr><tr><th style="text-align: left">Compression '
                'ratio</th><td style="text-align: left">1.0</td></tr></tbody></table><br>[1 2 3 4]'
            )

            self.assertIn(expected_html_table, obj._repr_html_())

        os.remove('array_data.h5')

    def test_repr_html_hdmf_io(self):
        with HDF5IO('array_data.h5', mode='w') as io:
            dataset = io._file.create_dataset(name='my_dataset', data=np.array([1, 2, 3, 4], dtype=np.int64))
            obj = self.ContainerWithData(data=dataset, str="hello")

            obj.read_io = DoNothingIO()

            expected_html_table = (
                'class="container-fields"><table class="data-info"><tbody><tr><th style="text-align: '
                'left">Data type</th><td style="text-align: left">int64</td></tr><tr><th style="text-align: left">'
                'Shape</th><td style="text-align: left">(4,)</td></tr><tr><th style="text-align: left">Array size'
                '</th><td style="text-align: left">32.00 bytes</td></tr></tbody></table><br>[1 2 3 4]'
            )

            self.assertIn(expected_html_table, obj._repr_html_())

        os.remove('array_data.h5')

    def test_repr_html_lindi_dataset(self):
        """Test HTML repr for datasets without get_storage_size method (e.g., LINDI datasets)."""

        # Create a regular HDF5 dataset using h5py
        with h5py.File('array_data.h5', 'w') as f:
            f.create_dataset('my_dataset', data=np.array([1, 2, 3, 4, 5, 6, 7, 8], dtype=np.int64))

        # Read the dataset and mock the id to simulate LINDI behavior
        with h5py.File('array_data.h5', 'r') as f:
            dataset = f['my_dataset']
            original_id = dataset.id

            # Create a wrapper that has all attributes except get_storage_size
            class MockDatasetId:
                """Mock DatasetID that raises AttributeError for get_storage_size."""
                def __getattr__(self, name):
                    if name == 'get_storage_size':
                        raise AttributeError(f"'{type(self).__name__}' object has no attribute 'get_storage_size'")
                    return getattr(original_id, name)

            mock_id = MockDatasetId()

            # Patch the dataset's id property
            with patch.object(type(dataset), 'id', new_callable=PropertyMock) as mock_id_prop:
                mock_id_prop.return_value = mock_id

                # Test the generate_dataset_html method directly
                result_html = HDF5IO.generate_dataset_html(dataset)

                # Expected HTML should include basic fields
                expected_fields = [
                    'Data type',
                    'Shape',
                    'Array size',
                ]

                for field in expected_fields:
                    self.assertIn(field, result_html)

                # The HTML should be generated without errors even though the dataset
                # doesn't have get_storage_size method (like LINDI datasets)
                self.assertIsInstance(result_html, str)

                # Should NOT include compressed size or compression ratio since get_storage_size is not available
                self.assertNotIn('Compressed size (bytes)', result_html)
                self.assertNotIn('Compression ratio', result_html)

        # Cleanup
        os.remove('array_data.h5')

    def test_repr_html_hdf5_dataset_closed_file(self):
        """Test that _repr_html_ shows a warning banner when the file is closed."""
        smc = SimpleMultiContainer(name='root')
        smc.add_container(Data(name='my_data', data=np.array([1, 2, 3, 4], dtype=np.int64)))

        with HDF5IO('test_closed.h5', manager=get_manager(), mode='w') as io:
            io.write(smc)

        with HDF5IO('test_closed.h5', manager=get_manager(), mode='r') as io:
            read_smc = io.read()

        # File is now closed
        html = read_smc._repr_html_()
        self.assertIn("<b>Warning:</b>", html)
        self.assertIn("The file backing this object is closed", html)

        os.remove('test_closed.h5')

    def test_repr_html_hdf5_dataset_field_closed_file(self):
        """Test that _repr_html_ gracefully renders a closed h5py dataset field."""
        with h5py.File('test_closed_field.h5', 'w') as f:
            f.create_dataset('my_dataset', data=np.array([1, 2, 3, 4], dtype=np.int64))

        io = HDF5IO('test_closed_field.h5', mode='r')
        dataset = io._file['my_dataset']
        obj = self.ContainerWithData(data=dataset, str="hello")
        # Set read_io manually to simulate this container being read from disk
        obj.read_io = io
        io.close()

        # File is now closed — accessing dataset.shape raises RuntimeError
        html = obj._repr_html_()
        self.assertIn("<b>Warning:</b>", html)
        self.assertIn("unable to render", html)
        self.assertIn("file backing this object is closed", html)

        os.remove('test_closed_field.h5')

    def test_repr_html_no_warning_banner_when_file_open(self):
        """Test that _repr_html_ does not show a warning banner when the file is open."""
        smc = SimpleMultiContainer(name='root')
        smc.add_container(Data(name='my_data', data=np.array([1, 2, 3, 4], dtype=np.int64)))

        with HDF5IO('test_open.h5', manager=get_manager(), mode='w') as io:
            io.write(smc)

        with HDF5IO('test_open.h5', manager=get_manager(), mode='r') as io:
            read_smc = io.read()
            html = read_smc._repr_html_()
            self.assertNotIn("Warning", html)
            self.assertNotIn("unable to render", html)

        os.remove('test_open.h5')

    def test_repr_html_no_warning_banner_without_io(self):
        """Test that _repr_html_ does not show a warning banner when there is no read_io."""
        obj = self.ContainerWithData(data=np.array([1, 2, 3]), str="hello")
        html = obj._repr_html_()
        self.assertNotIn("Warning", html)

    def test_repr_html_field_rendering_error_shows_exception_message(self):
        """Test that an error rendering a field in _generate_field_html shows the exception message."""
        obj = self.ContainerWithData(data=np.array([1, 2, 3]), str="hello")

        # Patch _generate_array_html to raise a non-file-closed error
        with patch.object(type(obj), '_generate_array_html', side_effect=ValueError("custom error")):
            html = obj._repr_html_()
        self.assertIn("unable to render", html)
        self.assertIn("custom error", html)


class TestData(TestCase):

    def test_constructor_scalar(self):
        """Test that constructor works correctly on scalar data
        """
        data_obj = Data('my_data', 'foobar')
        self.assertEqual(data_obj.data, 'foobar')

    def test_bool_true(self):
        """Test that __bool__ method works correctly on data with len
        """
        data_obj = Data('my_data', [1, 2, 3, 4, 5])
        self.assertTrue(data_obj)

    def test_bool_false(self):
        """Test that __bool__ method works correctly on empty data
        """
        data_obj = Data('my_data', [])
        self.assertFalse(data_obj)

    def test_shape_nparray(self):
        """
        Test that shape works for np.array
        """
        data_obj = Data('my_data', np.arange(10).reshape(2, 5))
        self.assertTupleEqual(data_obj.shape, (2, 5))

    def test_shape_list(self):
        """
        Test that shape works for np.array
        """
        data_obj = Data('my_data', [[0, 1, 2, 3, 4], [0, 1, 2, 3, 4]])
        self.assertTupleEqual(data_obj.shape, (2, 5))


    def test_repr_html_shows_array_data(self):
        """The HTML representation of a Data object shows its data."""
        data_obj = Data('my_data', np.array([1, 2, 3, 4], dtype=np.int64))
        html = data_obj._repr_html_()
        self.assertIn('<h3>my_data (Data)</h3>', html)
        self.assertIn('title=".data"><b>data</b>', html)
        self.assertIn('NumPy array<br>', html)
        self.assertIn('<br>[1 2 3 4]', html)

    def test_repr_html_shows_list_data_as_array(self):
        """List data is shown like array data, and large lists are summarized."""
        html = Data('my_data', [1, 2, 3])._repr_html_()
        self.assertIn('NumPy array<br>', html)
        self.assertIn('<br>[1 2 3]', html)
        html = Data('big', list(range(100000)))._repr_html_()
        self.assertIn('Shape</th><td style="text-align: left">(100000,)</td>', html)
        self.assertLess(len(html), 5000)

    def test_repr_html_vectordata_shows_description_and_data(self):
        """A VectorData object shows its description field and its data."""
        html = VectorData(name='col', description='a column', data=np.array([1, 2, 3], dtype=np.int64))._repr_html_()
        self.assertIn('<span class="field-value">a column</span>', html)
        self.assertIn('<br>[1 2 3]', html)

    def test_data_child_renders_data_in_parent_html(self):
        """A Data object held as a child field of a Container shows its data in the parent's HTML."""

        class ContainerWithDataChild(Container):
            __fields__ = ({'name': 'values', 'child': True},)

            @docval({'name': 'values', 'type': Data, 'doc': 'a Data child'})
            def __init__(self, **kwargs):
                super().__init__('parent')
                self.values = kwargs['values']

        obj = ContainerWithDataChild(values=Data('values', np.array([4, 5, 6], dtype=np.int64)))
        html = obj._repr_html_()
        self.assertIn("<b>values <span style='font-weight: normal; color: #888;'>(Data)</span></b>", html)
        self.assertIn('title=".values.data"><b>data</b>', html)
        self.assertIn('<br>[4 5 6]', html)


class TestAbstractContainerFieldsConf(TestCase):

    def test_bad_fields_type(self):
        msg = "'__fields__' must be of type tuple"
        with self.assertRaisesWith(TypeError, msg):
            class BadFieldsType(AbstractContainer):
                __fields__ = {'name': 'field1'}

    def test_bad_field_conf_key(self):
        msg = "Unrecognized key 'child' in __fields__ config 'field1' on BadFieldConfKey"
        with self.assertRaisesWith(ValueError, msg):
            class BadFieldConfKey(AbstractContainer):
                __fields__ = ({'name': 'field1', 'child': True}, )

    def test_bad_field_missing_name(self):
        msg = "must specify 'name' if using dict in __fields__"
        with self.assertRaisesWith(ValueError, msg):
            class BadFieldConfKey(AbstractContainer):
                __fields__ = ({'child': True}, )

    @staticmethod
    def find_all_properties(klass):
        return [attr for attr in dir(klass) if isinstance(getattr(klass, attr, None), property)]

    def test_empty_fields(self):
        class EmptyFields(AbstractContainer):
            __fields__ = tuple()

        self.assertTupleEqual(EmptyFields.__fields__, tuple())
        self.assertTupleEqual(EmptyFields._get_fields(), tuple())
        self.assertTupleEqual(EmptyFields.get_fields_conf(), tuple())

        props = TestAbstractContainerFieldsConf.find_all_properties(EmptyFields)
        expected = ['all_objects', 'children', 'container_source', 'data_type', 'fields', 'modified',
                    'name', 'object_id', 'parent', 'read_io']
        self.assertListEqual(props, expected)

    def test_named_fields(self):
        class NamedFields(AbstractContainer):
            __fields__ = ('field1', 'field2')

            @docval({'name': 'field2', 'doc': 'field2 doc', 'type': str})
            def __init__(self, **kwargs):
                super().__init__('test name')
                self.field2 = kwargs['field2']

        self.assertTupleEqual(NamedFields.__fields__, ('field1', 'field2'))
        self.assertIs(NamedFields._get_fields(), NamedFields.__fields__)

        expected = ({'doc': None, 'name': 'field1'},
                    {'doc': 'field2 doc', 'name': 'field2'})
        self.assertTupleEqual(NamedFields.get_fields_conf(), expected)

        props = TestAbstractContainerFieldsConf.find_all_properties(NamedFields)
        expected = ['all_objects', 'children', 'container_source', 'data_type',
                    'field1', 'field2', 'fields', 'modified', 'name', 'object_id',
                    'parent', 'read_io']
        self.assertListEqual(props, expected)

        f1_doc = getattr(NamedFields, 'field1').__doc__
        self.assertIsNone(f1_doc)

        f2_doc = getattr(NamedFields, 'field2').__doc__
        self.assertEqual(f2_doc, 'field2 doc')

        obj = NamedFields('field2 value')
        self.assertIsNone(obj.field1)
        self.assertEqual(obj.field2, 'field2 value')

        obj.field1 = 'field1 value'
        msg = "can't set attribute 'field2' -- already set"
        with self.assertRaisesWith(AttributeError, msg):
            obj.field2 = 'field2 value'
        obj.field2 = None  # None value does nothing
        self.assertEqual(obj.field2, 'field2 value')

    def test_with_doc(self):
        """Test that __fields__ related attributes are set correctly.

        Also test that the docstring for fields are not overridden by the docstring in the docval of __init__ if a doc
        is provided in cls.__fields__.
        """
        class NamedFieldsWithDoc(AbstractContainer):
            __fields__ = ({'name': 'field1', 'doc': 'field1 orig doc'},
                          {'name': 'field2', 'doc': 'field2 orig doc'})

            @docval({'name': 'field2', 'doc': 'field2 doc', 'type': str})
            def __init__(self, **kwargs):
                super().__init__('test name')
                self.field2 = kwargs['field2']

        expected = ({'doc': 'field1 orig doc', 'name': 'field1'},
                    {'doc': 'field2 orig doc', 'name': 'field2'})
        self.assertTupleEqual(NamedFieldsWithDoc.get_fields_conf(), expected)

        f1_doc = getattr(NamedFieldsWithDoc, 'field1').__doc__
        self.assertEqual(f1_doc, 'field1 orig doc')

        f2_doc = getattr(NamedFieldsWithDoc, 'field2').__doc__
        self.assertEqual(f2_doc, 'field2 orig doc')

    def test_not_settable(self):
        """Test that __fields__ related attributes are set correctly.

        Also test that the docstring for fields are not overridden by the docstring in the docval of __init__ if a doc
        is provided in cls.__fields__.
        """
        class NamedFieldsNotSettable(AbstractContainer):
            __fields__ = ({'name': 'field1', 'settable': True},
                          {'name': 'field2', 'settable': False})

        expected = ({'doc': None, 'name': 'field1', 'settable': True},
                    {'doc': None, 'name': 'field2', 'settable': False})
        self.assertTupleEqual(NamedFieldsNotSettable.get_fields_conf(), expected)

        obj = NamedFieldsNotSettable('test name')

        obj.field1 = 'field1 value'
        with self.assertRaises(AttributeError):
            obj.field2 = 'field2 value'

    def test_inheritance(self):
        class NamedFields(AbstractContainer):
            __fields__ = ({'name': 'field1', 'doc': 'field1 doc', 'settable': False}, )

        class NamedFieldsChild(NamedFields):
            __fields__ = ({'name': 'field2'}, )

        self.assertTupleEqual(NamedFieldsChild.__fields__, ('field1', 'field2'))
        self.assertIs(NamedFieldsChild._get_fields(), NamedFieldsChild.__fields__)

        expected = ({'doc': 'field1 doc', 'name': 'field1', 'settable': False},
                    {'doc': None, 'name': 'field2'})
        self.assertTupleEqual(NamedFieldsChild.get_fields_conf(), expected)

        props = TestAbstractContainerFieldsConf.find_all_properties(NamedFieldsChild)
        expected = ['all_objects', 'children', 'container_source', 'data_type',
                    'field1', 'field2', 'fields', 'modified', 'name', 'object_id',
                    'parent', 'read_io']
        self.assertListEqual(props, expected)

    def test_inheritance_override(self):
        class NamedFields(AbstractContainer):
            __fields__ = ({'name': 'field1'}, )

        class NamedFieldsChild(NamedFields):
            __fields__ = ({'name': 'field1', 'doc': 'overridden field', 'settable': False}, )

        self.assertEqual(NamedFieldsChild._get_fields(), ('field1', ))
        ret = NamedFieldsChild.get_fields_conf()
        self.assertEqual(ret[0], {'name': 'field1', 'doc': 'overridden field', 'settable': False})

        # obj = NamedFieldsChild('test name')
        # with self.assertRaises(AttributeError):
        #     obj.field1 = 'field1 value'

    def test_mult_inheritance_base_mixin(self):
        class NamedFields(AbstractContainer):
            __fields__ = ({'name': 'field1', 'doc': 'field1 doc', 'settable': False}, )

        class BlankMixin:
            pass

        class NamedFieldsChild(NamedFields, BlankMixin):
            __fields__ = ({'name': 'field2'}, )

        self.assertTupleEqual(NamedFieldsChild.__fields__, ('field1', 'field2'))
        self.assertIs(NamedFieldsChild._get_fields(), NamedFieldsChild.__fields__)

    def test_mult_inheritance_base_container(self):
        class NamedFields(AbstractContainer):
            __fields__ = ({'name': 'field1', 'doc': 'field1 doc', 'settable': False}, )

        class BlankMixin:
            pass

        class NamedFieldsChild(BlankMixin, NamedFields):
            __fields__ = ({'name': 'field2'}, )

        self.assertTupleEqual(NamedFieldsChild.__fields__, ('field1', 'field2'))
        self.assertIs(NamedFieldsChild._get_fields(), NamedFieldsChild.__fields__)


class TestContainerFieldsConf(TestCase):

    def test_required_name(self):
        class ContainerRequiredName(Container):
            __fields__ = ({'name': 'field1', 'required_name': 'field1 value'}, )

            @docval({'name': 'field1', 'doc': 'field1 doc', 'type': None, 'default': None})
            def __init__(self, **kwargs):
                super().__init__('test name')
                self.field1 = kwargs['field1']

        msg = ("Field 'field1' on ContainerRequiredName has a required name and must be a subclass of "
               "AbstractContainer.")
        with self.assertRaisesWith(ValueError, msg):
            ContainerRequiredName('field1 value')

        obj1 = Container('test container')
        msg = "Field 'field1' on ContainerRequiredName must be named 'field1 value'."
        with self.assertRaisesWith(ValueError, msg):
            ContainerRequiredName(obj1)

        obj2 = Container('field1 value')
        obj3 = ContainerRequiredName(obj2)
        self.assertIs(obj3.field1, obj2)

        obj4 = ContainerRequiredName()
        self.assertIsNone(obj4.field1)

    def test_child(self):
        child_obj1 = Container('test child 1')
        obj1 = ContainerWithChild(child_obj1)
        self.assertIs(child_obj1.parent, obj1)

        child_obj2 = Container('test child 2')
        obj3 = ContainerWithChild((child_obj1, child_obj2))
        self.assertIs(child_obj1.parent, obj1)  # child1 parent is already set
        self.assertIs(child_obj2.parent, obj3)  # child1 parent is already set

        child_obj3 = Container('test child 3')
        obj4 = ContainerWithChild({'test child 3': child_obj3})
        self.assertIs(child_obj3.parent, obj4)

        obj2 = ContainerWithChild()
        self.assertIsNone(obj2.field1)

    def test_setter_set_modified(self):

        child_obj1 = Container('test child 1')
        obj1 = ContainerWithChild()
        obj1.set_modified(False)  # set to False so that we can test that it is set to True next
        obj1.field1 = child_obj1
        self.assertTrue(obj1.modified)
        self.assertIs(obj1.field1, child_obj1)

        obj3 = ContainerWithChild()
        obj3.set_modified(False)  # set to False so that we can test that it is set to True next
        obj3.field1 = child_obj1  # child_obj1 already has a parent
        self.assertTrue(obj3.modified)
        self.assertIs(obj3.field1, child_obj1)


class TestChangeFieldsName(TestCase):

    def test_fields(self):
        class ContainerNewFields(Container):
            _fieldsname = '__newfields__'
            __newfields__ = ({'name': 'field1', 'doc': 'field1 doc'}, )

            @docval({'name': 'field1', 'doc': 'field1 doc', 'type': None, 'default': None})
            def __init__(self, **kwargs):
                super().__init__('test name')
                self.field1 = kwargs['field1']

        self.assertTupleEqual(ContainerNewFields.__newfields__, ('field1', ))
        self.assertIs(ContainerNewFields._get_fields(), ContainerNewFields.__newfields__)

        expected = ({'doc': 'field1 doc', 'name': 'field1'}, )
        self.assertTupleEqual(ContainerNewFields.get_fields_conf(), expected)

    def test_fields_inheritance(self):
        class ContainerOldFields(Container):
            __fields__ = ({'name': 'field1', 'doc': 'field1 doc'}, )

            @docval({'name': 'field1', 'doc': 'field1 doc', 'type': None, 'default': None})
            def __init__(self, **kwargs):
                super().__init__('test name')
                self.field1 = kwargs['field1']

        class ContainerNewFields(ContainerOldFields):
            _fieldsname = '__newfields__'
            __newfields__ = ({'name': 'field2', 'doc': 'field2 doc'}, )

            @docval({'name': 'field1', 'doc': 'field1 doc', 'type': None, 'default': None},
                    {'name': 'field2', 'doc': 'field2 doc', 'type': None, 'default': None})
            def __init__(self, **kwargs):
                super().__init__(kwargs['field1'])
                self.field2 = kwargs['field2']

        self.assertTupleEqual(ContainerNewFields.__newfields__, ('field1', 'field2'))
        self.assertIs(ContainerNewFields._get_fields(), ContainerNewFields.__newfields__)

        expected = ({'doc': 'field1 doc', 'name': 'field1'},
                    {'doc': 'field2 doc', 'name': 'field2'}, )
        self.assertTupleEqual(ContainerNewFields.get_fields_conf(), expected)
