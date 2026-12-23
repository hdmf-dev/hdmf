from h5py import File, HardLink, SoftLink

from hdmf.backends.hdf5 import HDF5IO
from hdmf.build import BuildManager, ObjectMapper
from hdmf.container import Container, MultiContainerInterface
from hdmf.spec import GroupSpec
from hdmf.testing import TestCase, remove_test_file

from tests.unit.helpers.utils import create_test_type_map, get_temp_filepath


class Item(Container):
    pass


class ItemFile(MultiContainerInterface):
    """A root container that can hold the same Item in two fields, which are stored in different groups."""

    __clsconf__ = [
        {'attr': 'raw', 'type': Item, 'add': 'add_raw', 'get': 'get_raw'},
        {'attr': 'results', 'type': Item, 'add': 'add_result', 'get': 'get_result'},
    ]


class ItemFileMapper(ObjectMapper):

    def __init__(self, spec):
        super().__init__(spec)
        for name in ('raw', 'results'):
            group_spec = spec.get_group(name)
            self.unmap(group_spec)
            self.map_spec(name, group_spec.get_data_type('Item'))


def get_manager():
    item_spec = GroupSpec(doc='An item', data_type_def='Item')
    file_spec = GroupSpec(
        doc='A file with two groups of items',
        data_type_def='ItemFile',
        groups=[
            GroupSpec(
                doc='A group of items',
                name=name,
                groups=[GroupSpec(doc='The items', data_type_inc='Item', quantity='*')],
            )
            for name in ('raw', 'results')
        ],
    )
    return BuildManager(create_test_type_map(
        specs=[item_spec, file_spec],
        container_classes={'Item': Item, 'ItemFile': ItemFile},
        mappers={'ItemFile': ItemFileMapper},
    ))


class TestContainerInTwoGroups(TestCase):
    """Test that a container in two fields of its parent is stored in one group and linked in the other."""

    def setUp(self):
        self.path = get_temp_filepath()
        self.export_path = get_temp_filepath()

    def tearDown(self):
        remove_test_file(self.path)
        remove_test_file(self.export_path)

    def write_file(self, in_results):
        item = Item('item1')
        item_file = ItemFile(name='root', raw=[item], results=[item] if in_results else [])
        with HDF5IO(self.path, manager=get_manager(), mode='w') as io:
            io.write(item_file)

    def check_file(self, path):
        with File(path, 'r') as f:
            link_types = {name: type(f[name].get('item1', getlink=True)) for name in ('raw', 'results')}
        self.assertDictEqual(link_types, {'raw': HardLink, 'results': SoftLink})
        with HDF5IO(path, manager=get_manager(), mode='r') as io:
            item_file = io.read()
            self.assertIs(item_file.get_raw('item1'), item_file.get_result('item1'))

    def test_write(self):
        self.write_file(in_results=True)
        self.check_file(self.path)

    def test_append(self):
        """Test adding a container that was read from the file to a second field."""
        self.write_file(in_results=False)
        with HDF5IO(self.path, manager=get_manager(), mode='a') as io:
            item_file = io.read()
            item_file.add_result(item_file.get_raw('item1'))
            io.write(item_file)
        self.check_file(self.path)

    def test_append_modified(self):
        """Test adding a modified container that was read from the file to a second field."""
        self.write_file(in_results=False)
        with HDF5IO(self.path, manager=get_manager(), mode='a') as io:
            item_file = io.read()
            item_file.get_raw('item1').set_modified()
            item_file.add_result(item_file.get_raw('item1'))
            io.write(item_file)
        self.check_file(self.path)

    def test_export(self):
        """Test adding a container that was read from the file to a second field and exporting."""
        self.write_file(in_results=False)
        with HDF5IO(self.path, manager=get_manager(), mode='r') as read_io:
            item_file = read_io.read()
            item_file.add_result(item_file.get_raw('item1'))
            with HDF5IO(self.export_path, mode='w') as export_io:
                export_io.export(src_io=read_io, container=item_file)
        self.check_file(self.export_path)
