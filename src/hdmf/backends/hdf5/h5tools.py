import logging
import math
import os.path
import warnings
from collections import deque
from functools import partial
from pathlib import Path, PurePosixPath as pp

import numpy as np
import h5py
from h5py import (File, Group, Dataset, special_dtype, SoftLink, ExternalLink, Reference,
                  RegionReference, check_dtype)

from .h5_utils import (BuilderH5ReferenceDataset, BuilderH5TableDataset, H5DataIO,
                       H5SpecReader, H5SpecWriter, HDF5IODataChunkIteratorQueue)
from ..io import HDMFIO
from ..errors import UnsupportedOperation
from ..warnings import BrokenLinkWarning
from ...build import (Builder, GroupBuilder, DatasetBuilder, LinkBuilder, BuildManager,
                      ReferenceBuilder, TypeMap, ObjectMapper)
from ...container import Container
from ...data_utils import AbstractDataChunkIterator
from ...spec import RefSpec, DtypeSpec, NamespaceCatalog
from ...utils import (docval, getargs, popargs, get_data_shape, get_docval, StrDataset, is_zarr_array,
                      get_basic_array_info, generate_array_html_repr, _is_collection, _get_length)
from ..utils import NamespaceToBuilderHelper, WriteStatusTracker

ROOT_NAME = 'root'
SPEC_LOC_ATTR = '.specloc'
H5_TEXT = special_dtype(vlen=str)
H5_BINARY = special_dtype(vlen=bytes)
H5_REF = special_dtype(ref=Reference)

RDCC_NBYTES = 32*2**20  # set raw data chunk cache size = 32 MiB

MAX_CHUNK_NBYTES = 2**32 - 1  # HDF5 versions before 2.0 only support chunks smaller than 4 GiB

H5PY_3 = h5py.__version__.startswith('3')


class HDF5IO(HDMFIO):

    __ns_spec_path = 'namespace'  # path to the namespace dataset within a namespace group

    @staticmethod
    def can_read(path):
        """Determines whether a given path is readable by the HDF5IO class"""
        if not os.path.isfile(path):
            return False
        try:
            with h5py.File(path, "r"):
                return True
        except IOError:
            return False

    @docval({'name': 'path', 'type': (str, Path), 'doc': 'the path to the HDF5 file', 'default': None},
            {'name': 'mode', 'type': str,
             'doc': ('the mode to open the HDF5 file with, one of ("w", "r", "r+", "a", "w-", "x"). '
                     'See `h5py.File <http://docs.h5py.org/en/latest/high/file.html#opening-creating-files>`_ for '
                     'more details.'),
             'default': 'r'},
            {'name': 'manager', 'type': (TypeMap, BuildManager),
             'doc': 'the BuildManager or a TypeMap to construct a BuildManager to use for I/O', 'default': None},
            {'name': 'comm', 'type': 'Intracomm',
             'doc': 'the MPI communicator to use for parallel I/O', 'default': None},
            {'name': 'file', 'type': [File, "S3File", "RemFile"],
             'doc': 'a pre-existing h5py.File, S3File, or RemFile object', 'default': None},
            {'name': 'driver', 'type': str, 'doc': 'driver for h5py to use when opening HDF5 file', 'default': None},
            {
                'name': 'aws_region',
                'type': str,
                'doc': 'If driver is ros3, then specify the aws region of the url.',
                'default': None
            },
            {'name': 'herd_path', 'type': str,
             'doc': 'The path to read/write the HERD file', 'default': None},)
    def __init__(self, **kwargs):
        """Open an HDF5 file for IO.
        """
        self.logger = logging.getLogger('%s.%s' % (self.__class__.__module__, self.__class__.__qualname__))
        path, manager, mode, comm, file_obj, driver, aws_region, herd_path = popargs('path', 'manager', 'mode',
                                                                                       'comm', 'file', 'driver',
                                                                                       'aws_region', 'herd_path',
                                                                                       kwargs)

        self.__open_links = []  # keep track of other files opened from links in this file
        self.__file = None  # This will be set below, but set to None first in case an error occurs and we need to close

        path = self.__check_path_file_obj(path, file_obj)

        if file_obj is None and not os.path.exists(path) and (mode == 'r' or mode == 'r+') and driver != 'ros3':
            msg = "Unable to open file %s in '%s' mode. File does not exist." % (path, mode)
            raise UnsupportedOperation(msg)

        if file_obj is None and os.path.exists(path) and (mode == 'w-' or mode == 'x'):
            msg = "Unable to open file %s in '%s' mode. File already exists." % (path, mode)
            raise UnsupportedOperation(msg)

        if manager is None:
            manager = BuildManager(TypeMap(NamespaceCatalog()))
        elif isinstance(manager, TypeMap):
            manager = BuildManager(manager)
        self.__driver = driver
        self.__aws_region = aws_region
        self.__comm = comm
        self.__mode = mode
        self.__file = file_obj
        super().__init__(manager, source=path, herd_path=herd_path)
        # NOTE: source is not set if path is None and file_obj is passed
        self.__built = dict() # keep track of each builder for each dataset/group/link for each file
        self.__read = dict() # keep track of which files have been read. Key is the filename value is the builder
        self.__ref_queue = deque()  # a queue of the references that need to be added
        self.__dci_queue = HDF5IODataChunkIteratorQueue()  # a queue of DataChunkIterators that need to be exhausted
        ObjectMapper.no_convert(Dataset)
        self._written_builders = WriteStatusTracker()  # track which builders were written (or read) by this IO object

    @property
    def comm(self):
        """The MPI communicator to use for parallel I/O."""
        return self.__comm

    @property
    def _file(self):
        return self.__file

    @property
    def driver(self):
        return self.__driver

    @property
    def aws_region(self):
        return self.__aws_region

    @classmethod
    def __check_path_file_obj(cls, path, file_obj):
        if isinstance(path, Path):
            path = str(path)

        if path is None and file_obj is None:
            raise ValueError("Either the 'path' or 'file' argument must be supplied.")

        if path is not None and file_obj is not None:  # consistency check
            if os.path.abspath(file_obj.filename) != os.path.abspath(path):
                msg = ("You argued '%s' as this object's path, but supplied a file with filename: %s"
                       % (path, file_obj.filename))
                raise ValueError(msg)

        return path

    @classmethod
    def __resolve_file_obj(cls, path, file_obj, driver, aws_region=None):
        """Helper function to return a File when loading or getting namespaces from a file."""
        path = cls.__check_path_file_obj(path, file_obj)

        if file_obj is None:
            file_kwargs = dict()
            if driver is not None:
                file_kwargs.update(driver=driver)

                if aws_region is not None:
                    file_kwargs.update(aws_region=bytes(aws_region, "ascii"))
            file_obj = File(path, 'r', **file_kwargs)
        return file_obj

    @classmethod
    @docval(
        {
            'name': 'namespace_catalog',
            'type': (NamespaceCatalog, TypeMap),
            'doc': 'the NamespaceCatalog or TypeMap to load namespaces into'
        },
        {'name': 'path', 'type': (str, Path), 'doc': 'the path to the HDF5 file', 'default': None},
        {'name': 'namespaces', 'type': list, 'doc': 'the namespaces to load', 'default': None},
        {'name': 'file', 'type': File, 'doc': 'a pre-existing h5py.File object', 'default': None},
        {'name': 'driver', 'type': str, 'doc': 'driver for h5py to use when opening HDF5 file', 'default': None},
        {
            'name': 'aws_region',
            'type': str,
            'doc': 'If driver is ros3, then specify the aws region of the url.',
            'default': None
        },
        returns=("dict mapping the names of the loaded namespaces to a dict mapping included namespace names and "
                    "the included data types"),
        rtype=dict
    )
    def load_namespaces(cls, **kwargs):
        """Load cached namespaces from a file into the provided NamespaceCatalog or TypeMap.

        If `file` is not supplied, then an :py:class:`h5py.File` object will be opened for the given `path`, the
        namespaces will be read, and the File object will be closed. If `file` is supplied, then
        the given File object will be read from and not closed.

        :raises ValueError: if both `path` and `file` are supplied but `path` is not the same as the path of `file`
        """
        namespace_catalog, path, namespaces, file_obj, driver, aws_region = popargs(
            'namespace_catalog', 'path', 'namespaces', 'file', 'driver', 'aws_region', kwargs)

        open_file_obj = cls.__resolve_file_obj(path, file_obj, driver, aws_region=aws_region)
        if file_obj is None:  # need to close the file object that we just opened
            with open_file_obj:
                return cls.__load_namespaces(namespace_catalog, namespaces, open_file_obj)
        return cls.__load_namespaces(namespace_catalog, namespaces, open_file_obj)

    @docval(
        {
            'name': 'namespace_catalog',
            'type': (NamespaceCatalog, TypeMap),
            'doc': 'the NamespaceCatalog or TypeMap to load namespaces into'
        },
        {'name': 'namespaces', 'type': list, 'doc': 'the namespaces to load', 'default': None}
    )
    def load_namespaces_io(self, **kwargs):
        """Load cached namespaces from this HDF5IO object into the provided NamespaceCatalog or TypeMap."""
        namespace_catalog, namespaces = getargs('namespace_catalog', 'namespaces', kwargs)
        if not self.__file:
            raise UnsupportedOperation("Cannot load namespaces from closed HDF5 file '%s'" % self.source)
        return self.__load_namespaces(namespace_catalog, namespaces, self.__file)

    @classmethod
    def __load_namespaces(cls, namespace_catalog, namespaces, file_obj):
        if not cls.__check_specloc(file_obj):
            return {}

        namespace_versions = cls.__get_namespaces(file_obj)

        spec_group = file_obj[file_obj.attrs[SPEC_LOC_ATTR]]
        if namespaces is None:
            namespaces = list(spec_group.keys())

        readers = dict()
        for ns in namespaces:
            latest_version = namespace_versions[ns]
            ns_group = spec_group[ns][latest_version]
            readers[ns] = H5SpecReader(ns_group)

        d = namespace_catalog.load_namespaces(cls.__ns_spec_path, reader=readers)
        return d

    @classmethod
    def __check_specloc(cls, file_obj):
        return SPEC_LOC_ATTR in file_obj.attrs

    @classmethod
    @docval({'name': 'path', 'type': (str, Path), 'doc': 'the path to the HDF5 file', 'default': None},
            {'name': 'file', 'type': File, 'doc': 'a pre-existing h5py.File object', 'default': None},
            {'name': 'driver', 'type': str, 'doc': 'driver for h5py to use when opening HDF5 file', 'default': None},
            {'name': 'aws_region', 'type': str, 'doc': 'If driver is ros3, then specify the aws region of the url.',
             'default': None},
            returns="dict mapping names to versions of the namespaces in the file", rtype=dict)
    def get_namespaces(cls, **kwargs):
        """Get the names and versions of the cached namespaces from a file.

        If ``file`` is not supplied, then an :py:class:`h5py.File` object will be opened for the given ``path``, the
        namespaces will be read, and the File object will be closed. If `file` is supplied, then
        the given File object will be read from and not closed.

        If there are multiple versions of a namespace cached in the file, then only the latest one (using alphanumeric
        ordering) is returned. This is the version of the namespace that is loaded by HDF5IO.load_namespaces(...).

        :raises ValueError: if both `path` and `file` are supplied but `path` is not the same as the path of `file`.
        """
        path, file_obj, driver, aws_region = popargs('path', 'file', 'driver', 'aws_region', kwargs)

        open_file_obj = cls.__resolve_file_obj(path, file_obj, driver, aws_region=aws_region)
        if file_obj is None:  # need to close the file object that we just opened
            with open_file_obj:
                return cls.__get_namespaces(open_file_obj)
        return cls.__get_namespaces(open_file_obj)

    @classmethod
    def __get_namespaces(cls, file_obj):
        """Return a dict mapping namespace name to version string for the latest version of that namespace in the file.

        If there are multiple versions of a namespace cached in the file, then only the latest one (using alphanumeric
        ordering) is returned. This is the version of the namespace that is loaded by ``HDF5IO.load_namespaces``.
        """
        used_version_names = dict()
        if not cls.__check_specloc(file_obj):
            return used_version_names

        spec_group = file_obj[file_obj.attrs[SPEC_LOC_ATTR]]
        namespaces = list(spec_group.keys())
        for ns in namespaces:
            ns_group = spec_group[ns]
            # NOTE: by default, objects within groups are iterated in alphanumeric order
            version_names = list(ns_group.keys())
            if len(version_names) > 1:
                # prior to HDMF 1.6.1, extensions without a version were written under the group name "unversioned"
                # make sure that if there is another group representing a newer version, that is read instead
                if 'unversioned' in version_names:
                    version_names.remove('unversioned')
            if len(version_names) > 1:
                # as of HDMF 1.6.1, extensions without a version are written under the group name "None"
                # make sure that if there is another group representing a newer version, that is read instead
                if 'None' in version_names:
                    version_names.remove('None')
            used_version_names[ns] = version_names[-1]  # save the largest in alphanumeric order

        return used_version_names


    @docval({'name': 'container', 'type': Container, 'doc': 'the Container object to write'},
            {'name': 'cache_spec', 'type': bool,
             'doc': ('If True (default), cache specification to file (highly recommended). If False, do not cache '
                     'specification to file. The appropriate specification will then need to be loaded prior to '
                     'reading the file.'),
             'default': True},
            {'name': 'link_data', 'type': bool,
             'doc': 'If True (default), create external links to HDF5 Datasets. If False, copy HDF5 Datasets.',
             'default': True},
            {'name': 'exhaust_dci', 'type': bool,
             'doc': 'If True (default), exhaust DataChunkIterators one at a time. If False, exhaust them concurrently.',
             'default': True},
            {'name': 'herd', 'type': 'hdmf.common.resources.HERD',
             'doc': 'A HERD object to populate with references.',
             'default': None},
            {'name': 'expandable', 'type': (list, tuple),
             'default': ("VectorData", "ElementIdentifiers"),
             'doc': ('A list of data type names whose datasets (and subclasses) will be created as '
                     'expandable — maxshape is set based on the matching shape defined in the spec. '
                     'Default is ("VectorData", "ElementIdentifiers"), so only DynamicTable columns '
                     'and id are expandable. Pass an empty list/tuple to disable automatic expansion '
                     'entirely.')})
    def write(self, **kwargs):
        """Write the container to an HDF5 file."""
        if self.__mode == 'r':
            raise UnsupportedOperation(("Cannot write to file %s in mode '%s'. "
                                        "Please use mode 'r+', 'w', 'w-', 'x', or 'a'")
                                       % (self.source, self.__mode))

        cache_spec = popargs('cache_spec', kwargs)
        super().write(**kwargs)
        if cache_spec:
            self.__cache_spec()

    def __cache_spec(self):
        ref = self.__file.attrs.get(SPEC_LOC_ATTR)
        spec_group = None
        if ref is not None:
            spec_group = self.__file[ref]
        else:
            path = 'specifications'  # do something to figure out where the specifications should go
            spec_group = self.__file.require_group(path)
            self.__file.attrs[SPEC_LOC_ATTR] = spec_group.ref
        ns_catalog = self.manager.namespace_catalog
        for ns_name in ns_catalog.namespaces:
            ns_builder = NamespaceToBuilderHelper.convert_namespace(ns_catalog, ns_name)
            namespace = ns_catalog.get_namespace(ns_name)
            group_name = '%s/%s' % (ns_name, namespace.version)
            if group_name in spec_group:
                continue
            ns_group = spec_group.create_group(group_name)
            writer = H5SpecWriter(ns_group)
            ns_builder.export(self.__ns_spec_path, writer=writer)

    _export_args = (
        {'name': 'src_io', 'type': 'hdmf.backends.io.HDMFIO',
         'doc': 'the HDMFIO object for reading the data to export'},
        {'name': 'container', 'type': Container,
         'doc': ('the Container object to export. If None, then the entire contents of the HDMFIO object will be '
                 'exported'),
         'default': None},
        {'name': 'write_args', 'type': dict, 'doc': 'arguments to pass to :py:meth:`write_builder`',
         'default': None},
        {'name': 'cache_spec', 'type': bool, 'doc': 'whether to cache the specification to file',
         'default': True}
        # clear_cache is an arg on HDMFIO.export but it is intended for internal usage
        # so it is not available on HDF5IO
    )

    @docval(*_export_args)
    def export(self, **kwargs):
        """Export data read from a file from any backend to HDF5.

        See :py:meth:`hdmf.backends.io.HDMFIO.export` for more details.
        """
        if self.__mode != 'w':
            raise UnsupportedOperation("Cannot export to file %s in mode '%s'. Please use mode 'w'."
                                       % (self.source, self.__mode))

        src_io = getargs('src_io', kwargs)
        write_args, cache_spec = popargs('write_args', 'cache_spec', kwargs)
        if write_args is None:
            write_args = dict()

        if not isinstance(src_io, HDF5IO) and write_args.get('link_data', True):
            raise UnsupportedOperation("Cannot export from non-HDF5 backend %s to HDF5 with write argument "
                                       "link_data=True." % src_io.__class__.__name__)

        write_args['export_source'] = os.path.abspath(src_io.source) if src_io.source is not None else None
        ckwargs = kwargs.copy()
        ckwargs['write_args'] = write_args
        if not write_args.get('link_data', True):
            ckwargs['clear_cache'] = True
        super().export(**ckwargs)
        if cache_spec:
            # add any namespaces from the src_io that have not yet been loaded
            for namespace in src_io.manager.namespace_catalog.namespaces:
                if namespace not in self.manager.namespace_catalog.namespaces:
                    self.manager.namespace_catalog.add_namespace(
                        name=namespace,
                        namespace=src_io.manager.namespace_catalog.get_namespace(namespace)
                    )
            self.__cache_spec()

    @classmethod
    @docval({'name': 'path', 'type': str, 'doc': 'the path to the destination HDF5 file'},
            {'name': 'comm', 'type': 'Intracomm', 'doc': 'the MPI communicator to use for parallel I/O',
             'default': None},
            *_export_args)  # NOTE: src_io is required and is the second positional argument
    def export_io(self, **kwargs):
        """Export from one backend to HDF5 (class method).

        Convenience function for :py:meth:`export` where you do not need to
        instantiate a new ``HDF5IO`` object for writing. An ``HDF5IO`` object is created with mode 'w' and the given
        arguments.

        Example usage:

        .. code-block:: python

            old_io = HDF5IO('old.h5', 'r')
            HDF5IO.export_io(path='new_copy.h5', src_io=old_io)

        See :py:meth:`export` for more details.
        """
        path, comm = popargs('path', 'comm', kwargs)

        with HDF5IO(path=path, comm=comm, mode='w') as write_io:
            write_io.export(**kwargs)

    def read(self, **kwargs):
        if self.__mode == 'w' or self.__mode == 'w-' or self.__mode == 'x':
            raise UnsupportedOperation("Cannot read from file %s in mode '%s'. Please use mode 'r', 'r+', or 'a'."
                                       % (self.source, self.__mode))
        try:
            return super().read(**kwargs)
        except UnsupportedOperation as e:
            if str(e) == 'Cannot build data. There are no values.':  # pragma: no cover
                raise UnsupportedOperation("Cannot read data from file %s in mode '%s'. There are no values."
                                           % (self.source, self.__mode))

    @docval(returns='a GroupBuilder representing the data object', rtype=GroupBuilder)
    def read_builder(self):
        """
        Read data and return the GroupBuilder representing it.

        NOTE: On read, the Builder.source may will usually not be set of the Builders.
        NOTE: The Builder.location is used internally to ensure correct handling of links (in particular on export)
        and should be set on read for all GroupBuilder, DatasetBuilder, and LinkBuilder objects.
        """
        if not self.__file:
            raise UnsupportedOperation("Cannot read data from closed HDF5 file '%s'" % self.source)
        f_builder = self.__read.get(self.__file)
        # ignore cached specs when reading builder
        ignore = set()
        specloc = self.__file.attrs.get(SPEC_LOC_ATTR)
        if specloc is not None:
            ignore.add(self.__file[specloc].name)
        if f_builder is None:
            f_builder = self.__read_group(self.__file, ROOT_NAME, ignore=ignore)
            self.__read[self.__file] = f_builder
        return f_builder

    def __set_written(self, builder):
        """
        Helper function used to set the written status for builders

        :param builder: Builder object to be marked as written
        :type builder: Builder
        """
        self._written_builders.set_written(builder)

    def get_written(self, builder):
        """Return True if this builder has been written to (or read from) disk by this IO object, False otherwise.

        :param builder: Builder object to get the written flag for
        :type builder: Builder

        :return: True if the builder is found in self._written_builders using the builder ID, False otherwise
        """
        return self._written_builders.get_written(builder)

    def __set_built(self, fpath, id, builder):
        """
        Update self.__built to cache the given builder for the given file and id.

        :param fpath: Path to the HDF5 file containing the object
        :type fpath: str
        :param id: ID of the HDF5 object in the path
        :type id: h5py GroupID object
        :param builder: The builder to be cached
        """
        self.__built.setdefault(fpath, dict()).setdefault(id, builder)

    def __get_built(self, fpath, id):
        """
        Look up a builder for the given file and id in self.__built cache

        :param fpath: Path to the HDF5 file containing the object
        :type fpath: str
        :param id: ID of the HDF5 object in the path
        :type id: h5py GroupID object

        :return: Builder in the self.__built cache or None
        """

        fdict = self.__built.get(fpath)
        if fdict:
            return fdict.get(id)
        else:
            return None

    @docval({'name': 'h5obj', 'type': (Dataset, Group),
             'doc': 'the HDF5 object to the corresponding Builder object for'})
    def get_builder(self, **kwargs):
        """
        Get the builder for the corresponding h5py Group or Dataset

        :raises ValueError: When no builder has been constructed yet for the given h5py object
        """
        h5obj = getargs('h5obj', kwargs)
        fpath = h5obj.file.filename
        builder = self.__get_built(fpath, h5obj.id)
        if builder is None:
            msg = '%s:%s has not been built' % (fpath, h5obj.name)
            raise ValueError(msg)
        return builder

    @docval({'name': 'h5obj', 'type': (Dataset, Group),
             'doc': 'the HDF5 object to the corresponding Container/Data object for'})
    def get_container(self, **kwargs):
        """
        Get the container for the corresponding h5py Group or Dataset

        :raises ValueError: When no builder has been constructed yet for the given h5py object
        """
        h5obj = getargs('h5obj', kwargs)
        builder = self.get_builder(h5obj)
        container = self.manager.construct(builder)
        return container

    def __read_group(self, h5obj, name=None, ignore=set()):
        kwargs = {
            "attributes": self.__read_attrs(h5obj),
            "groups": dict(),
            "datasets": dict(),
            "links": dict()
        }

        for key, val in kwargs['attributes'].items():
            if isinstance(val, bytes):
                kwargs['attributes'][key] = val.decode('UTF-8')

        if name is None:
            name = str(os.path.basename(h5obj.name))
        for k in h5obj:
            sub_h5obj = h5obj.get(k)
            if sub_h5obj is not None:
                if sub_h5obj.name in ignore:
                    continue
                link_type = h5obj.get(k, getlink=True)
                if isinstance(link_type, (SoftLink, ExternalLink)):
                    # Reading links might be better suited in its own function
                    # get path of link (the key used for tracking what's been built)
                    target_path = link_type.path
                    target_obj = sub_h5obj.file[target_path]
                    builder_name = os.path.basename(target_path)
                    # get builder if already read, else build it
                    builder = self.__get_built(sub_h5obj.file.filename, target_obj.id)
                    if builder is None:
                        # NOTE: all links must have absolute paths
                        if isinstance(target_obj, Dataset):
                            builder = self.__read_dataset(target_obj, builder_name)
                        else:
                            builder = self.__read_group(target_obj, builder_name, ignore=ignore)
                        self.__set_built(sub_h5obj.file.filename, target_obj.id, builder)
                    link_builder = LinkBuilder(builder=builder, name=k, source=os.path.abspath(h5obj.file.filename))
                    link_builder.location = h5obj.name
                    self.__set_written(link_builder)
                    kwargs['links'][builder_name] = link_builder
                    if isinstance(link_type, ExternalLink):
                        self.__open_links.append(sub_h5obj)
                else:
                    builder = self.__get_built(sub_h5obj.file.filename, sub_h5obj.id)
                    obj_type = None
                    read_method = None
                    if isinstance(sub_h5obj, Dataset):
                        read_method = self.__read_dataset
                        obj_type = kwargs['datasets']
                    else:
                        read_method = partial(self.__read_group, ignore=ignore)
                        obj_type = kwargs['groups']
                    if builder is None:
                        builder = read_method(sub_h5obj)
                        self.__set_built(sub_h5obj.file.filename, sub_h5obj.id, builder)
                    obj_type[builder.name] = builder
            else:
                warnings.warn('Path to Group altered/broken at ' + os.path.join(h5obj.name, k), BrokenLinkWarning)
                kwargs['datasets'][k] = None
                continue
        kwargs['source'] = os.path.abspath(h5obj.file.filename)
        ret = GroupBuilder(name, **kwargs)
        ret.location = os.path.dirname(h5obj.name)
        self.__set_written(ret)
        return ret

    def __read_dataset(self, h5obj, name=None):
        kwargs = {
            "attributes": self.__read_attrs(h5obj),
            "dtype": h5obj.dtype,
            "maxshape": h5obj.maxshape
        }
        for key, val in kwargs['attributes'].items():
            if isinstance(val, bytes):
                kwargs['attributes'][key] = val.decode('UTF-8')

        if name is None:
            name = str(os.path.basename(h5obj.name))
        kwargs['source'] = os.path.abspath(h5obj.file.filename)
        ndims = len(h5obj.shape)
        if ndims == 0:  # read scalar
            scalar = h5obj[()]
            if isinstance(scalar, bytes):
                scalar = scalar.decode('UTF-8')

            if isinstance(scalar, RegionReference):
                raise UnsupportedOperation(
                    "Reading HDF5 region references as scalar object references is not supported"
                )
            elif isinstance(scalar, Reference):
                target = h5obj.file[scalar]
                target_builder = self.__read_ref(target)
                d = ReferenceBuilder(target_builder)
                kwargs['data'] = d
                kwargs['dtype'] = 'object'
            elif h5obj.dtype.kind == 'V':  # scalar compound data type
                kwargs['data'] = np.array(scalar, dtype=h5obj.dtype)
                cpd_dt = h5obj.dtype
                ref_cols = [check_dtype(ref=cpd_dt[i]) or check_dtype(vlen=cpd_dt[i]) for i in range(len(cpd_dt))]
                d = BuilderH5TableDataset(h5obj, self, ref_cols)
                kwargs['dtype'] = HDF5IO.__compound_dtype_to_list(h5obj.dtype, d.dtype)
            else:
                kwargs["data"] = scalar
        else:
            d = None
            if h5obj.dtype.kind == 'O' and len(h5obj) > 0:
                elem1 = h5obj[tuple([0] * (h5obj.ndim - 1) + [0])]
                if isinstance(elem1, (str, bytes)):
                    d = self._check_str_dtype(h5obj)
                elif isinstance(elem1, Reference):
                    d = BuilderH5ReferenceDataset(h5obj, self)
                    kwargs['dtype'] = d.dtype
            elif h5obj.dtype.kind == 'V':  # table / compound data type
                cpd_dt = h5obj.dtype
                ref_cols = [check_dtype(ref=cpd_dt[i]) or check_dtype(vlen=cpd_dt[i]) for i in range(len(cpd_dt))]
                d = BuilderH5TableDataset(h5obj, self, ref_cols)
                kwargs['dtype'] = HDF5IO.__compound_dtype_to_list(h5obj.dtype, d.dtype)
            else:
                d = h5obj
            kwargs["data"] = d
        ret = DatasetBuilder(name, **kwargs)
        ret.location = os.path.dirname(h5obj.name)
        self.__set_written(ret)
        return ret

    def _check_str_dtype(self, h5obj):
        dtype = h5obj.dtype
        if dtype.kind == 'O':
            if dtype.metadata.get('vlen') is str and H5PY_3:
                return StrDataset(h5obj, None)
        return h5obj

    @classmethod
    def __compound_dtype_to_list(cls, h5obj_dtype, dset_dtype):
        ret = []
        for name, dtype in zip(h5obj_dtype.fields, dset_dtype):
            ret.append({'name': name, 'dtype': dtype})
        return ret

    def __read_attrs(self, h5obj):
        ret = dict()
        for k, v in h5obj.attrs.items():
            if k == SPEC_LOC_ATTR:  # ignore cached spec
                continue
            if isinstance(v, Reference):
                ret[k] = self.__read_ref(h5obj.file[v])
            else:
                ret[k] = v
        return ret

    def __read_ref(self, h5obj):
        ret = None
        ret = self.__get_built(h5obj.file.filename, h5obj.id)
        if ret is None:
            if isinstance(h5obj, Dataset):
                ret = self.__read_dataset(h5obj)
            elif isinstance(h5obj, Group):
                ret = self.__read_group(h5obj)
            else:
                raise ValueError("h5obj must be a Dataset or a Group - got %s" % str(h5obj))
            self.__set_built(h5obj.file.filename, h5obj.id, ret)
        return ret

    def open(self):
        if self.__file is None:
            open_flag = self.__mode
            kwargs = dict(rdcc_nbytes=RDCC_NBYTES)
            if self.comm:
                kwargs.update(driver='mpio', comm=self.comm)

            if self.driver is not None:
                kwargs.update(driver=self.driver)

                if self.driver == "ros3" and self.aws_region is not None:
                    kwargs.update(aws_region=bytes(self.aws_region, "ascii"))

            self.__file = File(self.source, open_flag, **kwargs)

    def close(self, close_links=True):
        """Close this file and any files linked to from this file.

        :param close_links: Whether to close all files linked to from this file. (default: True)
        :type close_links: bool
        """
        if close_links:
            self.close_linked_files()
        try:
            if self.__file is not None:
                self.__file.close()
        except AttributeError:
            # Do not do anything in case that self._file does not exist. This
            # may happen in case that an error occurs before HDF5IO has been fully
            # setup in __init__, e.g,. if a child class (such as NWBHDF5IO) raises
            # an error before self.__file has been created
            self.__file = None

    def is_open(self) -> bool:
        """Check whether this HDF5IO object is open for reading/writing."""
        # Return False if file is None or closed
        return bool(self.__file)

    def close_linked_files(self):
        """Close all opened, linked-to files.

        MacOS and Linux automatically release the linked-to file after the linking file is closed, but Windows does
        not, which prevents the linked-to file from being deleted or truncated. Use this method to close all opened,
        linked-to files.
        """
        # Make sure
        try:
            for obj in self.__open_links:
                if obj:
                    obj.file.close()
        except AttributeError:
            # Do not do anything in case that self.__open_links does not exist. This
            # may happen in case that an error occurs before HDF5IO has been fully
            # setup in __init__, e.g,. if a child class (such as NWBHDF5IO) raises
            # an error before self.__open_links has been created.
            pass
        finally:
            self.__open_links = []

    @docval({'name': 'builder', 'type': GroupBuilder, 'doc': 'the GroupBuilder object representing the HDF5 file'},
            {'name': 'link_data', 'type': bool,
             'doc': 'If not specified otherwise link (True) or copy (False) HDF5 Datasets', 'default': True},
            {'name': 'exhaust_dci', 'type': bool,
             'doc': 'exhaust DataChunkIterators one at a time. If False, exhaust them concurrently',
             'default': True},
            {'name': 'export_source', 'type': str,
             'doc': 'The source of the builders when exporting', 'default': None},
            {'name': 'expandable', 'type': (list, tuple),
             'default': ("VectorData", "ElementIdentifiers"),
             'doc': ('A list of data type names whose datasets (and subclasses) will be created as '
                     'expandable — maxshape is set based on the matching shape defined in the spec. '
                     'Default is ("VectorData", "ElementIdentifiers"), so only DynamicTable columns '
                     'and id are expandable. Pass an empty list/tuple to disable automatic expansion '
                     'entirely.')})
    def write_builder(self, **kwargs):
        f_builder = popargs('builder', kwargs)
        self.logger.debug("Writing GroupBuilder '%s' to path '%s' with kwargs=%s"
                          % (f_builder.name, self.source, kwargs))
        for gbldr in f_builder.groups.values():
            self.write_group(self.__file, gbldr, **kwargs)
        for dbldr in f_builder.datasets.values():
            self.write_dataset(self.__file, dbldr, **kwargs)
        for lbldr in f_builder.links.values():
            self.write_link(self.__file, lbldr, export_source=kwargs.get("export_source"))
        self.set_attributes(self.__file, f_builder.attributes)
        self.__add_refs()
        self.__dci_queue.exhaust_queue()
        self.__set_written(f_builder)
        self.logger.debug("Done writing %s '%s' to path '%s'" %
                          (f_builder.__class__.__qualname__, f_builder.name, self.source))

    def __add_refs(self):
        '''
        Add all references in the file.

        References get queued to be added at the end of write. This is because
        the current traversal algorithm (i.e. iterating over GroupBuilder items)
        does not happen in a guaranteed order. We need to figure out what objects
        will be references, and then write them after we write everything else.
        '''
        failed = set()
        while len(self.__ref_queue) > 0:
            call = self.__ref_queue.popleft()
            self.logger.debug("Adding reference with call id %d from queue (length %d)"
                              % (id(call), len(self.__ref_queue)))
            try:
                call()
            except KeyError:
                if id(call) in failed:
                    raise RuntimeError('Unable to resolve reference')
                self.logger.debug("Adding reference with call id %d failed. Appending call to queue" % id(call))
                failed.add(id(call))
                self.__ref_queue.append(call)

    @classmethod
    def get_type(cls, data):
        if isinstance(data, str):
            return H5_TEXT
        elif isinstance(data, bytes):
            return H5_BINARY
        elif isinstance(data, Container):
            return H5_REF
        elif not _is_collection(data):
            if isinstance(data, np.ndarray) and data.ndim == 0:
                # Zarr v3 returns 0-d arrays from data[0]. Their numpy string, bytes and object
                # types have no size, so infer the type from the Python value they hold.
                # numpy dtype kinds of strings and bytes: fixed-length unicode (U), fixed-length bytes (S),
                # Python objects (O), and variable-length strings (T, numpy 2's StringDType)
                string_and_object_kinds = "USOT"
                if data.dtype.kind in string_and_object_kinds:
                    return cls.get_type(data.item())
                return data.dtype.type
            return type(data)
        else:
            if _get_length(data) == 0:
                if hasattr(data, 'dtype'):
                    return data.dtype
                else:
                    raise ValueError('cannot determine type for empty data')
            return cls.get_type(data[0])

    __dtypes = {
        "float": np.float32,
        "float32": np.float32,
        "double": np.float64,
        "float64": np.float64,
        "long": np.int64,
        "int64": np.int64,
        "int": np.int32,
        "int32": np.int32,
        "short": np.int16,
        "int16": np.int16,
        "int8": np.int8,
        "uint64": np.uint64,
        "uint": np.uint32,
        "uint32": np.uint32,
        "uint16": np.uint16,
        "uint8": np.uint8,
        "bool": np.bool_,
        "text": H5_TEXT,
        "utf": H5_TEXT,
        "utf8": H5_TEXT,
        "utf-8": H5_TEXT,
        "ascii": H5_BINARY,
        "bytes": H5_BINARY,
        "object": H5_REF,
        "isodatetime": H5_TEXT,
        "datetime": H5_TEXT,
    }

    @classmethod
    def __resolve_dtype__(cls, dtype, data):
        # TODO: These values exist, but I haven't solved them yet
        # binary
        # number

        # Use text dtype for Zarr datasets of strings. Zarr stores variable length strings
        # as objects, so we need to detect this special case here
        if is_zarr_array(data) and 'zarr_dtype' in data.attrs and data.attrs['zarr_dtype'] == 'str':
            return cls.__dtypes['text']

        dtype = cls.__resolve_dtype_helper__(dtype)
        if dtype is None:
            dtype = cls.get_type(data)
        return dtype

    @classmethod
    def __resolve_dtype_helper__(cls, dtype):
        if dtype is None:
            return None
        elif isinstance(dtype, str):
            return cls.__dtypes.get(dtype)
        elif isinstance(dtype, dict):
            return cls.__dtypes.get(dtype['reftype'])
        elif isinstance(dtype, np.dtype):
            # NOTE: some dtypes may not be supported, but we need to support writing of read-in compound types
            return dtype
        else:
            return np.dtype([(x['name'], cls.__resolve_dtype_helper__(x['dtype'])) for x in dtype])

    @docval({'name': 'obj', 'type': (Group, Dataset), 'doc': 'the HDF5 object to add attributes to'},
            {'name': 'attributes',
             'type': dict,
             'doc': 'a dict containing the attributes on the Group or Dataset, indexed by attribute name'})
    def set_attributes(self, **kwargs):
        obj, attributes = getargs('obj', 'attributes', kwargs)
        for key, value in attributes.items():
            try:
                if isinstance(value, (set, list, tuple)):
                    tmp = tuple(value)
                    if len(tmp) > 0:
                        if isinstance(tmp[0], (str, bytes)):
                            value = np.array(value, dtype=special_dtype(vlen=type(tmp[0])))
                        elif isinstance(tmp[0], Container):  # a list of references
                            self.__queue_ref(self._make_attr_ref_filler(obj, key, tmp))
                        else:
                            value = np.array(value)
                    self.logger.debug("Setting %s '%s' attribute '%s' to %s"
                                      % (obj.__class__.__name__, obj.name, key, value.__class__.__name__))
                    obj.attrs[key] = value
                elif isinstance(value, (Container, Builder, ReferenceBuilder)):  # a reference
                    self.__queue_ref(self._make_attr_ref_filler(obj, key, value))
                else:
                    self.logger.debug("Setting %s '%s' attribute '%s' to %s"
                                      % (obj.__class__.__name__, obj.name, key, value.__class__.__name__))
                    # kind 'U' is a fixed-length string, kind 'T' a numpy variable-length string
                    # (np.dtypes.StringDType). h5py writes strings through its own vlen str dtype.
                    if isinstance(value, np.ndarray) and value.dtype.kind in ('U', 'T'):
                        value = np.array(value, dtype=H5_TEXT)
                    obj.attrs[key] = value  # a regular scalar
            except Exception as e:
                msg = "unable to write attribute '%s' on object '%s'" % (key, obj.name)
                raise RuntimeError(msg) from e

    def _make_attr_ref_filler(self, obj, key, value):
        '''
            Make the callable for setting references to attributes
        '''
        self.logger.debug("Queueing set %s '%s' attribute '%s' to %s"
                          % (obj.__class__.__name__, obj.name, key, value.__class__.__name__))
        if isinstance(value, (tuple, list)):
            def _filler():
                ret = list()
                for item in value:
                    ret.append(self.__get_ref(item))
                obj.attrs[key] = ret
        else:
            def _filler():
                obj.attrs[key] = self.__get_ref(value)
        return _filler

    @docval({'name': 'parent', 'type': Group, 'doc': 'the parent HDF5 object'},
            {'name': 'builder', 'type': GroupBuilder, 'doc': 'the GroupBuilder to write'},
            {'name': 'link_data', 'type': bool,
             'doc': 'If not specified otherwise link (True) or copy (False) HDF5 Datasets', 'default': True},
            {'name': 'exhaust_dci', 'type': bool,
             'doc': 'exhaust DataChunkIterators one at a time. If False, exhaust them concurrently',
             'default': True},
            {'name': 'export_source', 'type': str,
             'doc': 'The source of the builders when exporting', 'default': None},
            {'name': 'expandable', 'type': (list, tuple),
             'default': ("VectorData", "ElementIdentifiers"),
             'doc': ('A list of data type names whose datasets (and subclasses) will be created as '
                     'expandable — maxshape is set based on the matching shape defined in the spec. '
                     'Default is ("VectorData", "ElementIdentifiers"), so only DynamicTable columns '
                     'and id are expandable. Pass an empty list/tuple to disable automatic expansion '
                     'entirely.')},
            returns='the Group that was created', rtype=Group)
    def write_group(self, **kwargs):
        parent, builder = popargs('parent', 'builder', kwargs)
        self.logger.debug("Writing GroupBuilder '%s' to parent group '%s'" % (builder.name, parent.name))
        if self.get_written(builder):
            self.logger.debug("    GroupBuilder '%s' is already written" % builder.name)
            group = parent[builder.name]
        else:
            self.logger.debug("    Creating group '%s'" % builder.name)
            group = parent.create_group(builder.name)
        # write all groups
        subgroups = builder.groups
        if subgroups:
            for sub_builder in subgroups.values():
                # do not create an empty group without attributes or links
                self.write_group(group, sub_builder, **kwargs)
        # write all datasets
        datasets = builder.datasets
        if datasets:
            for sub_builder in datasets.values():
                self.write_dataset(group, sub_builder, **kwargs)
        # write all links
        links = builder.links
        if links:
            for sub_builder in links.values():
                self.write_link(group, sub_builder, export_source=kwargs.get("export_source"))
        attributes = builder.attributes
        self.set_attributes(group, attributes)
        self.__set_written(builder)
        return group

    def __get_path(self, builder):
        """Get the path to the builder.

        Note that the root of the file has no name - it is just "/". Thus, the name of the root container is ignored.
        If builder.location is set then it is used as the path, otherwise the function
        determines the path by constructing it iteratively from the parents of the
        builder.
        """
        if builder.location is not None:
            path = os.path.normpath(os.path.join(builder.location, builder.name)).replace("\\", "/")
        else:
            curr = builder
            names = list()
            while curr.parent is not None:
                names.append(curr.name)
                curr = curr.parent
            delim = "/"
            path = "%s%s" % (delim, delim.join(reversed(names)))
        return path

    @docval({'name': 'parent', 'type': Group, 'doc': 'the parent HDF5 object'},
            {'name': 'builder', 'type': LinkBuilder, 'doc': 'the LinkBuilder to write'},
            {'name': 'export_source', 'type': str,
             'doc': 'The source of the builders when exporting', 'default': None},
            returns='the Link that was created', rtype=(SoftLink, ExternalLink))
    def write_link(self, **kwargs):
        parent, builder, export_source = getargs('parent', 'builder', 'export_source', kwargs)
        self.logger.debug("Writing LinkBuilder '%s' to parent group '%s'" % (builder.name, parent.name))
        if self.get_written(builder):
            self.logger.debug("    LinkBuilder '%s' is already written" % builder.name)
            return None
        name = builder.name
        target_builder = builder.builder
        path = self.__get_path(target_builder)
        # source will indicate target_builder's location
        if export_source is None:
            write_source = builder.source
        else:
            write_source = export_source

        parent_filename = os.path.abspath(parent.file.filename)
        if target_builder.source in (write_source, parent_filename):
            link_obj = SoftLink(path)
            self.logger.debug("    Creating SoftLink '%s/%s' to '%s'"
                              % (parent.name, name, link_obj.path))
        elif target_builder.source is not None:
            target_filename = os.path.abspath(target_builder.source)
            relative_path = os.path.relpath(target_filename, os.path.dirname(parent_filename))
            if target_builder.location is not None:
                path = target_builder.location + "/" + target_builder.name
            link_obj = ExternalLink(relative_path, path)
            self.logger.debug("    Creating ExternalLink '%s/%s' to '%s://%s'"
                              % (parent.name, name, link_obj.filename, link_obj.path))
        else:
            msg = 'cannot create external link to %s' % path
            raise ValueError(msg)
        parent[name] = link_obj
        self.__set_written(builder)
        return link_obj

    @docval({'name': 'parent', 'type': Group, 'doc': 'the parent HDF5 object'},
            {'name': 'builder', 'type': DatasetBuilder, 'doc': 'the DatasetBuilder to write'},
            {'name': 'link_data', 'type': bool,
             'doc': 'If not specified otherwise link (True) or copy (False) HDF5 Datasets', 'default': True},
            {'name': 'exhaust_dci', 'type': bool,
             'doc': 'exhaust DataChunkIterators one at a time. If False, exhaust them concurrently',
             'default': True},
            {'name': 'export_source', 'type': str,
             'doc': 'The source of the builders when exporting', 'default': None},
            {'name': 'expandable', 'type': (list, tuple),
             'default': ("VectorData", "ElementIdentifiers"),
             'doc': ('A list of data type names whose datasets (and subclasses) will be created as '
                     'expandable — maxshape is set based on the matching shape defined in the spec. '
                     'Default is ("VectorData", "ElementIdentifiers"), so only DynamicTable columns '
                     'and id are expandable. Pass an empty list/tuple to disable automatic expansion '
                     'entirely.')},
            returns='the Dataset that was created', rtype=Dataset)
    def write_dataset(self, **kwargs):  # noqa: C901
        """ Write a dataset to HDF5

        The function uses other dataset-dependent write functions, e.g,
        ``__scalar_fill__``, ``__list_fill__``, and ``__setup_chunked_dset__`` to write the data.
        """
        parent, builder, expandable = popargs('parent', 'builder', 'expandable', kwargs)
        link_data, exhaust_dci, export_source = getargs('link_data', 'exhaust_dci', 'export_source', kwargs)
        self.logger.debug("Writing DatasetBuilder '%s' to parent group '%s'" % (builder.name, parent.name))
        if self.get_written(builder):
            self.logger.debug("    DatasetBuilder '%s' is already written" % builder.name)
            return None
        name = builder.name
        data = builder.data
        matched_spec_shape = builder.matched_spec_shape
        dataio = None
        options = dict()  # dict with additional
        if isinstance(data, H5DataIO):
            options['io_settings'] = data.io_settings
            dataio = data
            link_data = data.link_data
            data = data.data
        else:
            options['io_settings'] = {}

        # Set maxshape to make datasets expandable. `expandable` is a list/tuple of data type names:
        # a dataset is made expandable if its data type (or an ancestor) is in the list. The default
        # list ("VectorData", "ElementIdentifiers") covers DynamicTable columns and id, which users
        # commonly need to append to. An empty list disables automatic expansion.
        if (
            expandable
            and 'maxshape' not in options['io_settings']
            and np.ndim(data) != 0
            and matched_spec_shape is not None
            and self.manager.get_builder_dt(builder) is not None
            and any(self.manager.is_sub_data_type(builder, dt) for dt in expandable)
        ):
            options['io_settings']['maxshape'] = matched_spec_shape

        # Keep the chunk shape of a Zarr array unless the user set one. A Zarr array that is stored as one chunk is
        # not considered chunked. Zarr allows chunks that are larger than the array, but HDF5 does not. Chunks that are
        # too large for HDF5 versions before 2.0 are ignored.
        if is_zarr_array(data) and 'chunks' not in options['io_settings'] and 0 not in data.shape:
            try:
                zarr_chunks = tuple(min(chunk, dim) for chunk, dim in zip(data.chunks, data.shape))
            except NotImplementedError:  # zarr v3 array with chunks of varying sizes, which HDF5 does not support
                zarr_chunks = data.shape
            if zarr_chunks != data.shape and math.prod(zarr_chunks) * data.dtype.itemsize <= MAX_CHUNK_NBYTES:
                options['io_settings']['chunks'] = zarr_chunks

        # Ensure chunking is explicitly enabled when maxshape requires it, so that
        # compute_default_chunk_shape can replace it with appropriately-sized chunks later.
        if 'maxshape' in options['io_settings'] and 'chunks' not in options['io_settings']:
            options['io_settings']['chunks'] = True

        attributes = builder.attributes
        options['dtype'] = builder.dtype
        dset = None
        link = None

        # The user provided an existing h5py dataset as input and asked to create a link to the dataset
        if isinstance(data, Dataset):
            data_filename = os.path.abspath(data.file.filename)
            if link_data:
                if export_source is None:  # not exporting
                    parent_filename = os.path.abspath(parent.file.filename)
                    if data_filename != parent_filename:  # create external link to data
                        relative_path = os.path.relpath(data_filename, os.path.dirname(parent_filename))
                        link = ExternalLink(relative_path, data.name)
                        self.logger.debug("    Creating ExternalLink '%s/%s' to '%s://%s'"
                                          % (parent.name, name, link.filename, link.path))
                    else:  # create soft link to dataset already in this file -- possible if mode == 'r+'
                        link = SoftLink(data.name)
                        self.logger.debug("    Creating SoftLink '%s/%s' to '%s'"
                                          % (parent.name, name, link.path))
                    parent[name] = link
                else:  # exporting
                    export_source = os.path.abspath(export_source)
                    parent_filename = os.path.abspath(parent.file.filename)
                    if data_filename != export_source:  # dataset is in different file than export source
                        # possible if user adds a link to a dataset in a different file after reading export source
                        # to memory
                        relative_path = os.path.relpath(data_filename, os.path.dirname(parent_filename))
                        link = ExternalLink(relative_path, data.name)
                        self.logger.debug("    Creating ExternalLink '%s/%s' to '%s://%s'"
                                          % (parent.name, name, link.filename, link.path))
                        parent[name] = link
                    elif parent.name != data.parent.name:  # dataset is in export source and has different path
                        # so create a soft link to the dataset in this file
                        # possible if user adds a link to a dataset in export source after reading to memory
                        # TODO check that there is/will be still a dataset at data.name -- if the dataset has
                        # been removed, then this link will be broken
                        link = SoftLink(data.name)
                        self.logger.debug("    Creating SoftLink '%s/%s' to '%s'"
                                          % (parent.name, name, link.path))
                        parent[name] = link
                    else:  # dataset is in export source and has same path as the builder, so copy the dataset
                        self.logger.debug("    Copying data from '%s://%s' to '%s/%s'"
                                          % (data.file.filename, data.name, parent.name, name))
                        parent.copy(source=data,
                                    dest=parent,
                                    name=name,
                                    expand_soft=False,
                                    expand_external=False,
                                    expand_refs=False,
                                    without_attrs=True)
                        dset = parent[name]
            else:
                # TODO add option for case where there are multiple links to the same dataset within a file:
                # instead of copying the dset N times, copy it once and create soft links to it within the file
                self.logger.debug("    Copying data from '%s://%s' to '%s/%s'"
                                  % (data.file.filename, data.name, parent.name, name))
                parent.copy(source=data,
                            dest=parent,
                            name=name,
                            expand_soft=False,
                            expand_external=False,
                            expand_refs=False,
                            without_attrs=True)
                dset = parent[name]

        #  Write a compound dataset, i.e, a dataset with compound data type
        elif isinstance(options['dtype'], list):
            # do some stuff to figure out what data is a reference
            refs = list()
            for i, dts in enumerate(options['dtype']):
                if self.__is_ref(dts):
                    refs.append(i)
            # If one or more of the parts of the compound data type are references then we need to deal with those
            if len(refs) > 0:
                try:
                    _dtype = self.__resolve_dtype__(options['dtype'], data)
                except Exception as exc:
                    msg = 'cannot add %s to %s - could not determine type' % (name, parent.name)
                    raise Exception(msg) from exc
                io_settings = options['io_settings']
                dset = parent.require_dataset(name, shape=(_get_length(data),), dtype=_dtype, **io_settings)
                self.__set_written(builder)
                self.logger.debug("Queueing reference resolution and set attribute on dataset '%s' containing "
                                  "object references. attributes: %s"
                                  % (name, list(attributes.keys())))

                @self.__queue_ref
                def _filler():
                    self.logger.debug("Resolving object references and setting attribute on dataset '%s' "
                                      "containing attributes: %s"
                                      % (name, list(attributes.keys())))
                    ret = list()
                    for item in data:
                        new_item = list(item)
                        for i in refs:
                            new_item[i] = self.__get_ref(item[i])
                        ret.append(tuple(new_item))
                    dset = parent[name]
                    dset[:] = ret
                    self.set_attributes(dset, attributes)

                return
            # If the compound data type contains only regular data (i.e., no references) then we can write it as usual
            elif np.ndim(data) == 0:
                dset = self.__scalar_fill__(parent, name, data, options)
            else:
                dset = self.__list_fill__(parent, name, data, options)
        # Write a dataset containing references, i.e., object reference.
        # NOTE: we can ignore options['io_settings'] for scalar data
        elif self.__is_ref(options['dtype']):
            _dtype = self.__dtypes.get(options['dtype'])
            # Write a scalar object reference dataset
            if isinstance(data, ReferenceBuilder):
                dset = parent.require_dataset(name, dtype=_dtype, shape=())
                self.__set_written(builder)
                self.logger.debug("Queueing reference resolution and set attribute on dataset '%s' containing an "
                                  "object reference. attributes: %s"
                                  % (name, list(attributes.keys())))

                @self.__queue_ref
                def _filler():
                    self.logger.debug("Resolving object reference and setting attribute on dataset '%s' "
                                      "containing attributes: %s"
                                      % (name, list(attributes.keys())))
                    ref = self.__get_ref(data.builder)
                    dset = parent[name]
                    dset[()] = ref
                    self.set_attributes(dset, attributes)
            # Write an array dataset of references
            else:
                # Write array of object references
                io_settings = options['io_settings']
                dset = parent.require_dataset(name, shape=(_get_length(data),), dtype=_dtype, **io_settings)
                self.__set_written(builder)
                self.logger.debug("Queueing reference resolution and set attribute on dataset '%s' containing "
                                  "object references. attributes: %s"
                                  % (name, list(attributes.keys())))

                @self.__queue_ref
                def _filler():
                    self.logger.debug("Resolving object references and setting attribute on dataset '%s' "
                                      "containing attributes: %s"
                                      % (name, list(attributes.keys())))
                    refs = list()
                    for item in data:
                        refs.append(self.__get_ref(item))
                    dset = parent[name]
                    dset[()] = refs
                    self.set_attributes(dset, attributes)
            return
        # write a "regular" dataset
        else:
            # Create an empty dataset
            if data is None:
                dset = self.__setup_empty_dset__(parent, name, options['io_settings'])
                dataio.dataset = dset
            # Write a scalar dataset containing a single string
            elif isinstance(data, (str, bytes)):
                dset = self.__scalar_fill__(parent, name, data, options)
            # Iterative write of a data chunk iterator
            elif isinstance(data, AbstractDataChunkIterator):
                dset = self.__setup_chunked_dset__(parent, name, data, options)
                self.__dci_queue.append(dataset=dset, data=data)
            # Write a regular in memory array (e.g., numpy array, list etc.)
            elif _is_collection(data):
                dset = self.__list_fill__(parent, name, data, options)
            # Write a regular scalar dataset
            else:
                dset = self.__scalar_fill__(parent, name, data, options)
        # Create the attributes on the dataset only if we are the primary and not just a Soft/External link
        if link is None:
            self.set_attributes(dset, attributes)
        # Validate the attributes on the linked dataset
        elif len(attributes) > 0:
            pass
        self.__set_written(builder)
        if exhaust_dci:
            self.__dci_queue.exhaust_queue()

    @classmethod
    def __scalar_fill__(cls, parent, name, data, options=None):
        dtype = None
        io_settings = {}
        if options is not None:
            dtype = options.get('dtype')
            io_settings = options.get('io_settings')
        if not isinstance(dtype, type):
            try:
                dtype = cls.__resolve_dtype__(dtype, data)
            except Exception as exc:
                msg = 'cannot add %s to %s - could not determine type' % (name, parent.name)
                raise Exception(msg) from exc
        # Read a zarr array into memory before creating the dataset so its read does not
        # run while the HDF5 lock is held (see __list_fill__ for the deadlock this avoids).
        if is_zarr_array(data):
            data = np.asarray(data)
        try:
            dset = parent.create_dataset(name, data=data, shape=None, dtype=dtype, **io_settings)
        except Exception as exc:
            msg = "Could not create scalar dataset %s in %s" % (name, parent.name)
            raise Exception(msg) from exc
        return dset

    @classmethod
    def __setup_chunked_dset__(cls, parent, name, data, options=None):
        """
        Setup a dataset for writing to one-chunk-at-a-time based on the given DataChunkIterator

        :param parent: The parent object to which the dataset should be added
        :type parent: h5py.Group, h5py.File
        :param name: The name of the dataset
        :type name: str
        :param data: The data to be written.
        :type data: DataChunkIterator
        :param options: Dict with options for creating a dataset. available options are 'dtype' and 'io_settings'
        :type options: dict

        """
        io_settings = {}
        if options is not None:
            if 'io_settings' in options:
                io_settings = options.get('io_settings')
        # Define the chunking options if the user has not set them explicitly. We need chunking for the iterative write.
        if 'chunks' not in io_settings:
            recommended_chunks = data.recommended_chunk_shape()
            io_settings['chunks'] = True if recommended_chunks is None else recommended_chunks
        # Define the shape of the data if not provided by the user
        if 'shape' not in io_settings:
            io_settings['shape'] = data.recommended_data_shape()
        # Define the maxshape of the data if not provided by the user
        if 'maxshape' not in io_settings:
            io_settings['maxshape'] = data.maxshape
        if 'dtype' not in io_settings:
            if (options is not None) and (options.get('dtype') is not None):
                io_settings['dtype'] = options['dtype']
            else:
                # fall back to the data's own dtype; passing dtype=None to create_dataset is deprecated
                # and silently stores the data as float32
                io_settings['dtype'] = data.dtype
            if isinstance(io_settings['dtype'], str):
                # map to real dtype if we were given a string
                io_settings['dtype'] = cls.__dtypes.get(io_settings['dtype'])
        # Replace chunks=True with computed chunk shape for better cloud access performance
        if io_settings.get('chunks') is True and 'shape' in io_settings and len(io_settings['shape']) > 0:
            io_settings['chunks'] = HDF5IO.compute_default_chunk_shape(io_settings['shape'], io_settings.get('dtype'))
        try:
            dset = parent.create_dataset(name, **io_settings)
        except Exception as exc:
            raise Exception("Could not create dataset %s in %s" % (name, parent.name)) from exc
        return dset

    @classmethod
    def __setup_empty_dset__(cls, parent, name, io_settings):
        """
        Setup a dataset for writing to one-chunk-at-a-time based on the given DataChunkIterator

        :param parent: The parent object to which the dataset should be added
        :type parent: h5py.Group, h5py.File
        :param name: The name of the dataset
        :type name: str
        :param data: The data to be written.
        :type data: DataChunkIterator
        :param options: Dict with options for creating a dataset. available options are 'dtype' and 'io_settings'
        :type options: dict

        """
        # Define the shape of the data if not provided by the user
        if 'shape' not in io_settings:
            raise ValueError(f"Cannot setup empty dataset {pp(parent.name, name)} without shape")
        if 'dtype' not in io_settings:
            raise ValueError(f"Cannot setup empty dataset {pp(parent.name, name)} without dtype")
        if isinstance(io_settings['dtype'], str):
            # map to real dtype if we were given a string
            io_settings['dtype'] = cls.__dtypes.get(io_settings['dtype'])
        # Replace chunks=True with computed chunk shape for better cloud access performance
        if io_settings.get('chunks') is True and 'shape' in io_settings and len(io_settings['shape']) > 0:
            io_settings['chunks'] = HDF5IO.compute_default_chunk_shape(io_settings['shape'], io_settings.get('dtype'))
        try:
            dset = parent.create_dataset(name, **io_settings)
        except Exception as exc:
            raise Exception("Could not create dataset %s in %s" % (name, parent.name)) from exc
        return dset

    @classmethod
    def __chunked_iter_fill__(cls, parent, name, data, options=None):
        """
        Write data to a dataset one-chunk-at-a-time based on the given DataChunkIterator

        :param parent: The parent object to which the dataset should be added
        :type parent: h5py.Group, h5py.File
        :param name: The name of the dataset
        :type name: str
        :param data: The data to be written.
        :type data: DataChunkIterator
        :param options: Dict with options for creating a dataset. available options are 'dtype' and 'io_settings'
        :type options: dict

        """
        dset = cls.__setup_chunked_dset__(parent, name, data, options=options)
        read = True
        while read:
            read = HDF5IODataChunkIteratorQueue._write_chunk(dset, data)
        return dset

    @classmethod
    def __list_fill__(cls, parent, name, data, options=None):
        # define the io settings and data type if necessary
        io_settings = {}
        dtype = None
        if options is not None:
            dtype = options.get('dtype')
            io_settings = options.get('io_settings')
        if not isinstance(dtype, type):
            try:
                dtype = cls.__resolve_dtype__(dtype, data)
            except Exception as exc:
                msg = 'cannot add %s to %s - could not determine type' % (name, parent.name)
                raise Exception(msg) from exc
        # define the data shape
        if 'shape' in io_settings:
            data_shape = io_settings.pop('shape')
        elif hasattr(data, 'shape'):
            data_shape = data.shape
        elif isinstance(dtype, np.dtype) and dtype.names is not None:  # check if compound dtype
            data_shape = (_get_length(data),)
        else:
            data_shape = get_data_shape(data)

        # Replace chunks=True with computed chunk shape for better cloud access performance
        if io_settings.get('chunks') is True and data_shape is not None and len(data_shape) > 0:
            io_settings['chunks'] = HDF5IO.compute_default_chunk_shape(data_shape, dtype)

        # Create the dataset
        try:
            dset = parent.create_dataset(name, shape=data_shape, dtype=dtype, **io_settings)
        except Exception as exc:
            msg = "Could not create dataset %s in %s with shape %s, dtype %s, and iosettings %s. %s" % \
                  (name, parent.name, str(data_shape), str(dtype), str(io_settings), str(exc))
            raise Exception(msg) from exc
        # Write the data
        if _get_length(data) > dset.shape[0]:
            new_shape = list(dset.shape)
            new_shape[0] = _get_length(data)
            dset.resize(new_shape)
        # Read a zarr array into memory before the assignment so its read does not run
        # while the HDF5 lock is held. zarr v3 dispatches reads to a background
        # event-loop thread; reading under the HDF5 lock can deadlock against a garbage
        # collection finalizer that acquires the same lock on that thread.
        if is_zarr_array(data):
            data = np.asarray(data)
        try:
            dset[:] = data
        except Exception as e:
            raise e
        return dset

    @docval({'name': 'container', 'type': (Builder, Container, ReferenceBuilder), 'doc': 'the object to reference',
             'default': None},
            returns='the reference', rtype=Reference)
    def __get_ref(self, **kwargs):
        container = getargs('container', kwargs)
        if container is None:
            return None
        if isinstance(container, Builder):
            self.logger.debug("Getting reference for %s '%s'" % (container.__class__.__name__, container.name))
            if isinstance(container, LinkBuilder):
                builder = container.target_builder
            else:
                builder = container
        elif isinstance(container, ReferenceBuilder):
            self.logger.debug("Getting reference for %s '%s'" % (container.__class__.__name__, container.builder.name))
            builder = container.builder
        else:
            self.logger.debug("Getting reference for %s '%s'" % (container.__class__.__name__, container.name))
            builder = self.manager.build(container)
        path = self.__get_path(builder)

        self.logger.debug("Getting reference at path '%s'" % path)
        return self.__file[path].ref

    @docval({'name': 'container', 'type': (Builder, Container, ReferenceBuilder), 'doc': 'the object to reference',
             'default': None},
            returns='the reference', rtype=Reference)
    def _create_ref(self, **kwargs):
        return self.__get_ref(**kwargs)

    @staticmethod
    def compute_default_chunk_shape(data_shape, dtype, target_chunk_bytes=4 * 1024 * 1024, neurodata_type=None):
        """Compute a chunk shape targeting a given number of bytes per chunk.

        h5py's default auto-chunking targets 8-500 KB chunks for datasets under 100 GB, depending on
        dataset size. This is too small for cloud access where each chunk may require a separate
        HTTP range request. This method targets larger chunks (default 4 MB) in the recommended
        2-16 MB range for cloud-hosted files.

        The algorithm keeps all dimensions except the first at their full size and adjusts the first
        dimension to reach the target chunk size. When a single slice along the first dimension
        already exceeds the target (e.g. mesoscale imaging frames), trailing dimensions are halved
        in place of the largest axis until the chunk fits within the target.

        Parameters
        ----------
        data_shape : tuple
            The shape of the dataset.
        dtype : numpy.dtype or type
            The data type, used to determine bytes per element.
        target_chunk_bytes : int
            Target chunk size in bytes. Default is 4 MB.
        neurodata_type : str
            Name of the neurodata type for this dataset. Unused by the default implementation;
            provided as a hook so subclasses can specialize chunking per type.

        Returns
        -------
        tuple or bool
            The computed chunk shape, or ``True`` to fall back to h5py auto-chunking when a shape
            cannot be computed (unsupported dtype or zero-length trailing dimension).
        """
        del neurodata_type  # extension hook for overrides; unused by default

        try:
            itemsize = np.dtype(dtype).itemsize
        except TypeError:
            return True  # fall back to h5py auto-chunking for unsupported dtypes

        # Elements per "row" (all dimensions except the first)
        elements_per_row = 1
        for s in data_shape[1:]:
            elements_per_row *= s
        bytes_per_row = elements_per_row * itemsize

        if bytes_per_row == 0:
            return True

        if bytes_per_row > target_chunk_bytes:
            # A single slice along the first axis already exceeds the target. Halve the largest
            # trailing dimension repeatedly until the chunk fits within the target.
            chunks = [1] + list(data_shape[1:])
            while int(np.prod(chunks)) * itemsize > target_chunk_bytes:
                idx = 1 + int(np.argmax(chunks[1:]))
                if chunks[idx] <= 1:
                    break
                chunks[idx] = max(1, chunks[idx] // 2)
            return tuple(chunks)

        # Compute first dimension to reach target chunk size
        first_dim = max(1, target_chunk_bytes // bytes_per_row)
        # Don't exceed the actual data size in the first dimension, but always at least 1
        first_dim = max(1, min(first_dim, data_shape[0]))

        return (first_dim,) + tuple(data_shape[1:])

    def __is_ref(self, dtype):
        if isinstance(dtype, DtypeSpec):
            return self.__is_ref(dtype.dtype)
        if isinstance(dtype, RefSpec):
            return True
        if isinstance(dtype, dict):  # may be dict from reading a compound dataset
            return self.__is_ref(dtype['dtype'])
        if isinstance(dtype, str):
            return dtype == DatasetBuilder.OBJECT_REF_TYPE
        return False

    def __queue_ref(self, func):
        '''Set aside filling dset with references

        dest[sl] = func()

        Args:
           dset: the h5py.Dataset that the references need to be added to
           sl: the np.s_ (slice) object for indexing into dset
           func: a function to call to return the chunk of data, with
                 references filled in
        '''
        # TODO: come up with more intelligent way of
        # queueing reference resolution, based on reference
        # dependency
        self.__ref_queue.append(func)

    @property
    def mode(self):
        """
        Return the HDF5 file mode. One of ("w", "r", "r+", "a", "w-", "x").
        """
        return self.__mode

    @classmethod
    @docval(*get_docval(H5DataIO.__init__))
    def set_dataio(cls, **kwargs):
        """
        Wrap the given Data object with an H5DataIO.

        This method is provided merely for convenience. It is the equivalent
        of the following:

        .. code-block:: python

            from hdmf.backends.hdf5 import H5DataIO
            data = ...
            data = H5DataIO(data)
        """
        return H5DataIO.__init__(**kwargs)

    @staticmethod
    def generate_dataset_html(dataset):
        """Generates an html representation for a dataset for the HDF5IO class"""

        array_info_dict = get_basic_array_info(dataset)
        if isinstance(dataset, h5py.Dataset):
            dataset_type = "HDF5 dataset"
            # get info from hdf5 dataset
            uncompressed_size = dataset.size * dataset.dtype.itemsize

            array_info_dict.update(
                {
                    "Chunk shape": dataset.chunks,
                    "Compression": dataset.compression,
                    "Compression opts": dataset.compression_opts,
                    "Uncompressed size (bytes)": uncompressed_size,
                }
            )
            try:  # Note: get_storage_size() may not be available for all dataset types (e.g., LINDI)
                compressed_size = dataset.id.get_storage_size()
                compression_ratio = uncompressed_size / compressed_size if compressed_size != 0 else "undefined"
                array_info_dict.update({
                    "Compressed size (bytes)": compressed_size,
                    "Compression ratio": compression_ratio,
                })
            except (AttributeError, TypeError):
                # If get_storage_size() is not available (e.g., for LINDI datasets),
                # just skip the compressed size and compression ratio
                pass

        elif isinstance(dataset, np.ndarray):
            dataset_type = "NumPy array"
        else:
            dataset_type = dataset.__class__.__name__

        repr_html = generate_array_html_repr(array_info_dict, dataset, dataset_type)

        return repr_html
