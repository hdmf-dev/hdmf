"""Test module to validate that HDF5IO is working"""
import gc
import os
import unittest
import warnings
import weakref
from io import BytesIO
from pathlib import Path
from unittest.mock import patch
import shutil
import tempfile
from glob import glob
import zipfile

import h5py
from h5py import SoftLink, HardLink, ExternalLink, File
from h5py import filters as h5py_filters

import numpy as np
import numpy.testing as npt

from hdmf.backends.hdf5 import H5DataIO
from hdmf.backends.hdf5.h5tools import HDF5IO, SPEC_LOC_ATTR, H5PY_3, H5_TEXT, H5_BINARY
from hdmf.backends.warnings import BrokenLinkWarning
from hdmf.backends.errors import UnsupportedOperation
from hdmf.build import (GroupBuilder, DatasetBuilder, BuildManager, TypeMap,
                        OrphanContainerBuildError, LinkBuilder, ReferenceBuilder)
from hdmf.container import Container, HERDManager
from hdmf import Data, docval
from hdmf.common import (DynamicTable, VectorData, SimpleMultiContainer, get_hdf5io, get_manager,
                         get_type_map)
from hdmf.data_utils import DataChunkIterator, GenericDataChunkIterator, InvalidDataIOError, append_data
from hdmf.spec import DatasetSpec
from hdmf.spec.catalog import SpecCatalog
from hdmf.spec.namespace import NamespaceCatalog, SpecNamespace
from hdmf.spec.spec import GroupSpec, DtypeSpec
from hdmf.testing import TestCase, H5RoundTripMixin, remove_test_file
from hdmf.common.resources import HERD
from hdmf.term_set import TermSet, TermSetWrapper
from hdmf.utils import get_data_shape

from tests.unit.helpers.utils import (Foo, FooBucket, FooFile, get_foo_buildmanager,
                              Baz, BazData, BazCpdData, BazBucket, get_baz_buildmanager,
                              CORE_NAMESPACE, create_load_namespace_yaml, get_temp_filepath,
                              CacheSpecTestHelper,
                              CustomGroupSpec, CustomDatasetSpec, CustomSpecNamespace,
                              QuxData, QuxBucket, get_qux_buildmanager)
from tests.unit.helpers.io import DoNothingIO

try:
    import zarr
    from zarr.dtype import VariableLengthBytes, VariableLengthUTF8
    SKIP_ZARR_TESTS = False
except ImportError:
    SKIP_ZARR_TESTS = True

try:
    import linkml_runtime  # noqa: F401
    LINKML_INSTALLED = True
except ImportError:
    LINKML_INSTALLED = False


class NumpyArrayGenericDataChunkIterator(GenericDataChunkIterator):
    def __init__(self, array: np.ndarray, **kwargs):
        self.array = array
        super().__init__(**kwargs)

    def _get_data(self, selection):
        return self.array[selection]

    def _get_maxshape(self):
        return self.array.shape

    def _get_dtype(self):
        return self.array.dtype


class H5IOTest(TestCase):
    """Tests for h5tools IO tools"""

    def setUp(self):
        self.path = get_temp_filepath()
        self.io = HDF5IO(self.path, mode='a')
        self.f = self.io._file

    def tearDown(self):
        self.io.close()
        os.remove(self.path)

    ##########################################
    #  __chunked_iter_fill__(...) tests
    ##########################################
    def test__chunked_iter_fill(self):
        """Matrix test of HDF5IO.__chunked_iter_fill__ using a DataChunkIterator with different parameters"""
        data_opts = {'iterator': range(10),
                     'numpy': np.arange(30).reshape(5, 2, 3),
                     'list': np.arange(30).reshape(5, 2, 3).tolist(),
                     'sparselist1': [1, 2, 3, None, None, None, None, 8, 9, 10],
                     'sparselist2': [None, None, 3],
                     'sparselist3': [1, 2, 3, None, None],  # note: cannot process None in ndarray
                     'nanlist': [[[1, 2, 3, np.nan, np.nan, 6], [np.nan, np.nan, 3, 4, np.nan, np.nan]],
                                 [[10, 20, 30, 40, np.nan, np.nan], [np.nan, np.nan, np.nan, np.nan, np.nan, np.nan]]]}
        buffer_size_opts = [1, 2, 3, 4]  # data is divisible by some of these, some not
        for data_type, data in data_opts.items():
            iter_axis_opts = [0, 1, 2]
            if data_type == 'iterator' or data_type.startswith('sparselist'):
                iter_axis_opts = [0]  # only one dimension

            for iter_axis in iter_axis_opts:
                for buffer_size in buffer_size_opts:
                    with self.subTest(data_type=data_type, iter_axis=iter_axis, buffer_size=buffer_size):
                        with warnings.catch_warnings(record=True):
                            # init may throw UserWarning for iterating over not-first dim of a list. ignore here
                            msg = ("Iterating over an axis other than the first dimension of list or tuple data "
                                   "involves converting the data object to a numpy ndarray, which may incur a "
                                   "computational cost.")
                            warnings.filterwarnings("ignore", message=msg, category=UserWarning)
                            dci = DataChunkIterator(data=data, buffer_size=buffer_size, iter_axis=iter_axis)

                        dset_name = '%s, %d, %d' % (data_type, iter_axis, buffer_size)
                        my_dset = HDF5IO.__chunked_iter_fill__(self.f, dset_name, dci)

                        if data_type == 'iterator':
                            self.assertListEqual(my_dset[:].tolist(), list(data))
                        elif data_type == 'numpy':
                            self.assertTrue(np.all(my_dset[:] == data))
                            self.assertTupleEqual(my_dset.shape, data.shape)
                        elif data_type == 'list' or data_type == 'nanlist':
                            data_np = np.array(data)
                            np.testing.assert_array_equal(my_dset[:], data_np)
                            self.assertTupleEqual(my_dset.shape, data_np.shape)
                        elif data_type.startswith('sparselist'):
                            # replace None in original data with default hdf5 fillvalue 0
                            data_zeros = np.where(np.equal(np.array(data), None), 0, data)
                            np.testing.assert_array_equal(my_dset[:], data_zeros)
                            self.assertTupleEqual(my_dset.shape, data_zeros.shape)

    ##########################################
    #  write_dataset tests: scalars
    ##########################################
    def test_write_dataset_scalar(self):
        a = 10
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', a, attributes={}))
        dset = self.f['test_dataset']
        self.assertTupleEqual(dset.shape, ())
        self.assertEqual(dset[()], a)

    def test_write_dataset_0d_ndarray(self):
        """Regression: writing a 0-d ndarray as a scalar dataset should work.

        A user computing a scalar attribute (e.g. a sampling rate) with an
        array-API-conforming library gets a 0-d array back. Converting to
        numpy via np.asarray() produces a 0-d ndarray, which they then pass
        to hdmf to store as an HDF5 dataset. Previously this crashed because
        the __len__ heuristic misidentified 0-d ndarrays as collections.
        """
        sampling_rate = np.asarray(30000.0)
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', sampling_rate, attributes={}))
        dset = self.f['test_dataset']
        self.assertTupleEqual(dset.shape, ())
        self.assertEqual(dset[()], 30000.0)

    def test_write_dataset_string(self):
        a = 'test string'
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', a, attributes={}))
        dset = self.f['test_dataset']
        self.assertTupleEqual(dset.shape, ())
        # self.assertEqual(dset[()].decode('utf-8'), a)
        read_a = dset[()]
        if isinstance(read_a, bytes):
            read_a = read_a.decode('utf-8')
        self.assertEqual(read_a, a)

    def test_write_dataset_scalar_compound(self):
        cmpd_dtype = np.dtype([('x', np.int32), ('y', np.float64)])
        a = np.array((1, 0.1), dtype=cmpd_dtype)
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', a,
                                                     dtype=[DtypeSpec('x', doc='x', dtype='int32'),
                                                            DtypeSpec('y', doc='y', dtype='float64')]))
        dset = self.f['test_dataset']
        self.assertTupleEqual(dset.shape, ())
        self.assertEqual(dset[()].tolist(), a.tolist())

    ##########################################
    #  write_dataset tests: TermSetWrapper
    ##########################################
    @unittest.skipIf(not LINKML_INSTALLED, "optional LinkML module is not installed")
    def test_write_dataset_TermSetWrapper(self):
        terms = TermSet(term_schema_path='tests/unit/example_test_term_set.yaml')
        a = TermSetWrapper(value=['Homo sapiens'], termset=terms)
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', a, attributes={}))
        dset = self.f['test_dataset']
        self.assertEqual(dset[0].decode('utf-8'), a.value[0])

    ##########################################
    #  write_dataset tests: lists
    ##########################################
    def test_write_dataset_list(self):
        a = np.arange(30).reshape(5, 2, 3)
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', a.tolist(), attributes={}))
        dset = self.f['test_dataset']
        self.assertTrue(np.all(dset[:] == a))

    def test_write_dataset_lol_strings(self):
        a = [['aa', 'bb'], ['cc', 'dd']]
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', a, attributes={}))
        dset = self.f['test_dataset']
        decoded_dset = [[item.decode('utf-8') if isinstance(item, bytes) else item for item in sublist]
                        for sublist in dset[:]]
        self.assertTrue(decoded_dset == a)

    def test_write_dataset_list_compound_datatype(self):
        a = np.array([(1, 2, 0.5), (3, 4, 0.5)], dtype=[('x', 'int'), ('y', 'int'), ('z', 'float')])
        dset_builder = DatasetBuilder(
                    name='test_dataset',
                    data=a.tolist(),
                    attributes={},
                    dtype=[
                        DtypeSpec('x', doc='x', dtype='int'),
                        DtypeSpec('y', doc='y', dtype='int'),
                        DtypeSpec('z', doc='z', dtype='float'),
                    ],
                )
        self.io.write_dataset(self.f, dset_builder)
        dset = self.f['test_dataset']
        for field in a.dtype.names:
            self.assertTrue(np.all(dset[field][:] == a[field]))

    def test_write_dataset_list_single_field_compound_datatype(self):
        """Test that a compound dtype with a single field can be written."""
        a = np.array([('val1',), ('val2',)], dtype=[('key', 'O')])
        dset_builder = DatasetBuilder(
            name='test_dataset',
            data=a.tolist(),
            attributes={},
            dtype=[
                DtypeSpec('key', doc='key', dtype='text'),
            ],
        )
        self.io.write_dataset(self.f, dset_builder)
        dset = self.f['test_dataset']
        self.assertEqual(dset.shape, (2,))
        self.assertEqual(dset['key'][0].decode('utf-8'), 'val1')
        self.assertEqual(dset['key'][1].decode('utf-8'), 'val2')

    def test_write_dataset_list_compress_gzip(self):
        a = H5DataIO(np.arange(30).reshape(5, 2, 3),
                     compression='gzip',
                     compression_opts=5,
                     shuffle=True,
                     fletcher32=True)
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', a, attributes={}))
        dset = self.f['test_dataset']
        self.assertTrue(np.all(dset[:] == a.data))
        self.assertEqual(dset.compression, 'gzip')
        self.assertEqual(dset.compression_opts, 5)
        self.assertEqual(dset.shuffle, True)
        self.assertEqual(dset.fletcher32, True)

    @unittest.skipIf("lzf" not in h5py_filters.encode,
                     "LZF compression not supported in this h5py library install")
    def test_write_dataset_list_compress_lzf(self):
        warn_msg = ("lzf compression may not be available on all installations of HDF5. Use of gzip is "
                    "recommended to ensure portability of the generated HDF5 files.")
        with self.assertWarnsWith(UserWarning, warn_msg):
            a = H5DataIO(np.arange(30).reshape(5, 2, 3),
                         compression='lzf',
                         shuffle=True,
                         fletcher32=True)
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', a, attributes={}))
        dset = self.f['test_dataset']
        self.assertTrue(np.all(dset[:] == a.data))
        self.assertEqual(dset.compression, 'lzf')
        self.assertEqual(dset.shuffle, True)
        self.assertEqual(dset.fletcher32, True)

    @unittest.skipIf("szip" not in h5py_filters.encode,
                     "SZIP compression not supported in this h5py library install")
    def test_write_dataset_list_compress_szip(self):
        warn_msg = ("szip compression may not be available on all installations of HDF5. Use of gzip is "
                    "recommended to ensure portability of the generated HDF5 files.")
        with self.assertWarnsWith(UserWarning, warn_msg):
            a = H5DataIO(np.arange(30).reshape(5, 2, 3),
                         compression='szip',
                         compression_opts=('ec', 16),
                         shuffle=True,
                         fletcher32=True)
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', a, attributes={}))
        dset = self.f['test_dataset']
        self.assertTrue(np.all(dset[:] == a.data))
        self.assertEqual(dset.compression, 'szip')
        self.assertEqual(dset.shuffle, True)
        self.assertEqual(dset.fletcher32, True)

    def test_write_dataset_list_compress_available_int_filters(self):
        a = H5DataIO(np.arange(30).reshape(5, 2, 3),
                     compression=1,
                     shuffle=True,
                     fletcher32=True,
                     allow_plugin_filters=True)
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', a, attributes={}))
        dset = self.f['test_dataset']
        self.assertTrue(np.all(dset[:] == a.data))
        self.assertEqual(dset.compression, 'gzip')
        self.assertEqual(dset.shuffle, True)
        self.assertEqual(dset.fletcher32, True)

    def test_write_dataset_list_enable_default_compress(self):
        a = H5DataIO(np.arange(30).reshape(5, 2, 3),
                     compression=True)
        self.assertEqual(a.io_settings['compression'], 'gzip')
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', a, attributes={}))
        dset = self.f['test_dataset']
        self.assertTrue(np.all(dset[:] == a.data))
        self.assertEqual(dset.compression, 'gzip')

    def test_write_dataset_list_disable_default_compress(self):
        msg = ("Compression disabled by compression=False setting. compression_opts parameter will, therefore, "
               "be ignored.")
        with self.assertWarnsWith(UserWarning, msg):
            a = H5DataIO(np.arange(30).reshape(5, 2, 3),
                         compression=False,
                         compression_opts=5)
        self.assertFalse('compression_ops' in a.io_settings)
        self.assertFalse('compression' in a.io_settings)

        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', a, attributes={}))
        dset = self.f['test_dataset']
        self.assertTrue(np.all(dset[:] == a.data))
        self.assertEqual(dset.compression, None)

    def test_write_dataset_list_chunked(self):
        a = H5DataIO(np.arange(30).reshape(5, 2, 3),
                     chunks=(1, 1, 3))
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', a, attributes={}))
        dset = self.f['test_dataset']
        self.assertTrue(np.all(dset[:] == a.data))
        self.assertEqual(dset.chunks, (1, 1, 3))

    def test_write_dataset_list_fillvalue(self):
        a = H5DataIO(np.arange(20).reshape(5, 4), fillvalue=-1)
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', a, attributes={}))
        dset = self.f['test_dataset']
        self.assertTrue(np.all(dset[:] == a.data))
        self.assertEqual(dset.fillvalue, -1)

    ##########################################
    #  write_dataset tests: tables
    ##########################################
    def test_write_table(self):
        cmpd_dt = np.dtype([('a', np.int32), ('b', np.float64)])
        data = np.zeros(10, dtype=cmpd_dt)
        data['a'][1] = 101
        data['b'][1] = 0.1
        dt = [{'name': 'a', 'dtype': 'int32', 'doc': 'a column'},
              {'name': 'b', 'dtype': 'float64', 'doc': 'b column'}]
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', data, attributes={}, dtype=dt))
        dset = self.f['test_dataset']
        self.assertEqual(dset['a'].tolist(), data['a'].tolist())
        self.assertEqual(dset['b'].tolist(), data['b'].tolist())

    def test_write_table_nested(self):
        b_cmpd_dt = np.dtype([('c', np.int32), ('d', np.float64)])
        cmpd_dt = np.dtype([('a', np.int32), ('b', b_cmpd_dt)])
        data = np.zeros(10, dtype=cmpd_dt)
        data['a'][1] = 101
        data['b']['c'] = 202
        data['b']['d'] = 10.1
        b_dt = [{'name': 'c', 'dtype': 'int32', 'doc': 'c column'},
                {'name': 'd', 'dtype': 'float64', 'doc': 'd column'}]
        dt = [{'name': 'a', 'dtype': 'int32', 'doc': 'a column'},
              {'name': 'b', 'dtype': b_dt, 'doc': 'b column'}]
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', data, attributes={}, dtype=dt))
        dset = self.f['test_dataset']
        self.assertEqual(dset['a'].tolist(), data['a'].tolist())
        self.assertEqual(dset['b'].tolist(), data['b'].tolist())

    ##########################################
    #  write_dataset tests: Iterable
    ##########################################
    def test_write_dataset_iterable(self):
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', range(10), attributes={}))
        dset = self.f['test_dataset']
        self.assertListEqual(dset[:].tolist(), list(range(10)))

    def test_write_dataset_iterable_multidimensional_array(self):
        a = np.arange(30).reshape(5, 2, 3)
        aiter = iter(a)
        daiter = DataChunkIterator.from_iterable(aiter, buffer_size=2)
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', daiter, attributes={}))
        dset = self.f['test_dataset']
        self.assertListEqual(dset[:].tolist(), a.tolist())

    def test_write_multi_dci_oaat(self):
        """
        Test writing multiple DataChunkIterators, one at a time
        """
        a = np.arange(30).reshape(5, 2, 3)
        b = np.arange(30, 60).reshape(5, 2, 3)
        aiter = iter(a)
        biter = iter(b)
        daiter1 = DataChunkIterator.from_iterable(aiter, buffer_size=2)
        daiter2 = DataChunkIterator.from_iterable(biter, buffer_size=2)
        builder = GroupBuilder("root")
        dataset1 = DatasetBuilder('test_dataset1', daiter1)
        dataset2 = DatasetBuilder('test_dataset2', daiter2)
        builder.set_dataset(dataset1)
        builder.set_dataset(dataset2)
        self.io.write_builder(builder)
        dset1 = self.f['test_dataset1']
        self.assertListEqual(dset1[:].tolist(), a.tolist())
        dset2 = self.f['test_dataset2']
        self.assertListEqual(dset2[:].tolist(), b.tolist())

    def test_write_multi_dci_conc(self):
        """
        Test writing multiple DataChunkIterators, concurrently
        """
        a = np.arange(30).reshape(5, 2, 3)
        b = np.arange(30, 60).reshape(5, 2, 3)
        aiter = iter(a)
        biter = iter(b)
        daiter1 = DataChunkIterator.from_iterable(aiter, buffer_size=2)
        daiter2 = DataChunkIterator.from_iterable(biter, buffer_size=2)
        builder = GroupBuilder("root")
        dataset1 = DatasetBuilder('test_dataset1', daiter1)
        dataset2 = DatasetBuilder('test_dataset2', daiter2)
        builder.set_dataset(dataset1)
        builder.set_dataset(dataset2)
        self.io.write_builder(builder)
        dset1 = self.f['test_dataset1']
        self.assertListEqual(dset1[:].tolist(), a.tolist())
        dset2 = self.f['test_dataset2']
        self.assertListEqual(dset2[:].tolist(), b.tolist())

    def test_write_dataset_iterable_multidimensional_array_compression(self):
        a = np.arange(30).reshape(5, 2, 3)
        aiter = iter(a)
        daiter = DataChunkIterator.from_iterable(aiter, buffer_size=2)
        wrapped_daiter = H5DataIO(data=daiter,
                                  compression='gzip',
                                  compression_opts=5,
                                  shuffle=True,
                                  fletcher32=True)
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', wrapped_daiter, attributes={}))
        dset = self.f['test_dataset']
        self.assertEqual(dset.shape, a.shape)
        self.assertListEqual(dset[:].tolist(), a.tolist())
        self.assertEqual(dset.compression, 'gzip')
        self.assertEqual(dset.compression_opts, 5)
        self.assertEqual(dset.shuffle, True)
        self.assertEqual(dset.fletcher32, True)

    #############################################
    #  write_dataset tests: data chunk iterator
    #############################################
    def test_write_dataset_data_chunk_iterator(self):
        dci = DataChunkIterator(data=np.arange(10), buffer_size=2)
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', dci, attributes={}, dtype=dci.dtype))
        dset = self.f['test_dataset']
        self.assertListEqual(dset[:].tolist(), list(range(10)))
        self.assertEqual(dset[:].dtype, dci.dtype)

    def test_write_dataset_data_chunk_iterator_with_compression(self):
        dci = DataChunkIterator(data=np.arange(10), buffer_size=2)
        wrapped_dci = H5DataIO(data=dci,
                               compression='gzip',
                               compression_opts=5,
                               shuffle=True,
                               fletcher32=True,
                               chunks=(2,))
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', wrapped_dci, attributes={}))
        dset = self.f['test_dataset']
        self.assertListEqual(dset[:].tolist(), list(range(10)))
        self.assertEqual(dset.compression, 'gzip')
        self.assertEqual(dset.compression_opts, 5)
        self.assertEqual(dset.shuffle, True)
        self.assertEqual(dset.fletcher32, True)
        self.assertEqual(dset.chunks, (2,))

    def test_pass_through_of_recommended_chunks(self):

        class DC(DataChunkIterator):
            def recommended_chunk_shape(self):
                return (5, 1, 1)

        dci = DC(data=np.arange(30).reshape(5, 2, 3))
        wrapped_dci = H5DataIO(data=dci,
                               compression='gzip',
                               compression_opts=5,
                               shuffle=True,
                               fletcher32=True)
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', wrapped_dci, attributes={}))
        dset = self.f['test_dataset']
        self.assertEqual(dset.chunks, (5, 1, 1))
        self.assertEqual(dset.compression, 'gzip')
        self.assertEqual(dset.compression_opts, 5)
        self.assertEqual(dset.shuffle, True)
        self.assertEqual(dset.fletcher32, True)

    def test_dci_h5dataset(self):
        data = np.arange(30).reshape(5, 2, 3)
        dci1 = DataChunkIterator(data=data, buffer_size=1, iter_axis=0)
        HDF5IO.__chunked_iter_fill__(self.f, 'test_dataset', dci1)
        dset = self.f['test_dataset']
        dci2 = DataChunkIterator(data=dset, buffer_size=2, iter_axis=2)

        chunk = dci2.next()
        self.assertTupleEqual(chunk.shape, (5, 2, 2))
        chunk = dci2.next()
        self.assertTupleEqual(chunk.shape, (5, 2, 1))

        # TODO test chunk data, shape, selection

        self.assertTupleEqual(dci2.recommended_data_shape(), data.shape)
        self.assertIsNone(dci2.recommended_chunk_shape())

    def test_dci_h5dataset_sparse_matched(self):
        data = [1, 2, 3, None, None, None, None, 8, 9, 10]
        dci1 = DataChunkIterator(data=data, buffer_size=3)
        HDF5IO.__chunked_iter_fill__(self.f, 'test_dataset', dci1)
        dset = self.f['test_dataset']
        dci2 = DataChunkIterator(data=dset, buffer_size=2)
        # dataset is read such that Nones in original data were not written, but are read as 0s

        self.assertTupleEqual(dci2.maxshape, (10,))
        self.assertEqual(dci2.dtype, np.dtype(int))
        count = 0
        for chunk in dci2:
            self.assertEqual(len(chunk.selection), 1)
            if count == 0:
                self.assertListEqual(chunk.data.tolist(), [1, 2])
                self.assertEqual(chunk.selection[0], slice(0, 2))
            elif count == 1:
                self.assertListEqual(chunk.data.tolist(), [3, 0])
                self.assertEqual(chunk.selection[0], slice(2, 4))
            elif count == 2:
                self.assertListEqual(chunk.data.tolist(), [0, 0])
                self.assertEqual(chunk.selection[0], slice(4, 6))
            elif count == 3:
                self.assertListEqual(chunk.data.tolist(), [0, 8])
                self.assertEqual(chunk.selection[0], slice(6, 8))
            elif count == 4:
                self.assertListEqual(chunk.data.tolist(), [9, 10])
                self.assertEqual(chunk.selection[0], slice(8, 10))
            count += 1

        self.assertEqual(count, 5)
        self.assertTupleEqual(dci2.recommended_data_shape(), (10,))
        self.assertIsNone(dci2.recommended_chunk_shape())

    def test_dci_h5dataset_sparse_unmatched(self):
        data = [1, 2, 3, None, None, None, None, 8, 9, 10]
        dci1 = DataChunkIterator(data=data, buffer_size=3)
        HDF5IO.__chunked_iter_fill__(self.f, 'test_dataset', dci1)
        dset = self.f['test_dataset']
        dci2 = DataChunkIterator(data=dset, buffer_size=4)
        # dataset is read such that Nones in original data were not written, but are read as 0s

        self.assertTupleEqual(dci2.maxshape, (10,))
        self.assertEqual(dci2.dtype, np.dtype(int))
        count = 0
        for chunk in dci2:
            self.assertEqual(len(chunk.selection), 1)
            if count == 0:
                self.assertListEqual(chunk.data.tolist(), [1, 2, 3, 0])
                self.assertEqual(chunk.selection[0], slice(0, 4))
            elif count == 1:
                self.assertListEqual(chunk.data.tolist(), [0, 0, 0, 8])
                self.assertEqual(chunk.selection[0], slice(4, 8))
            elif count == 2:
                self.assertListEqual(chunk.data.tolist(), [9, 10])
                self.assertEqual(chunk.selection[0], slice(8, 10))
            count += 1

        self.assertEqual(count, 3)
        self.assertTupleEqual(dci2.recommended_data_shape(), (10,))
        self.assertIsNone(dci2.recommended_chunk_shape())

    def test_dci_h5dataset_scalar(self):
        data = [1]
        dci1 = DataChunkIterator(data=data, buffer_size=3)
        HDF5IO.__chunked_iter_fill__(self.f, 'test_dataset', dci1)
        dset = self.f['test_dataset']
        dci2 = DataChunkIterator(data=dset, buffer_size=4)
        # dataset is read such that Nones in original data were not written, but are read as 0s

        self.assertTupleEqual(dci2.maxshape, (1,))
        self.assertEqual(dci2.dtype, np.dtype(int))
        count = 0
        for chunk in dci2:
            self.assertEqual(len(chunk.selection), 1)
            if count == 0:
                self.assertListEqual(chunk.data.tolist(), [1])
                self.assertEqual(chunk.selection[0], slice(0, 1))
            count += 1

        self.assertEqual(count, 1)
        self.assertTupleEqual(dci2.recommended_data_shape(), (1,))
        self.assertIsNone(dci2.recommended_chunk_shape())

    #############################################
    #  write_dataset tests: generic data chunk iterator
    #############################################
    def test_write_dataset_generic_data_chunk_iterator(self):
        array = np.arange(10)
        dci = NumpyArrayGenericDataChunkIterator(array=array)
        self.io.write_dataset(self.f, DatasetBuilder("test_dataset", dci, attributes={}, dtype=dci.dtype))
        dset = self.f["test_dataset"]
        self.assertListEqual(dset[:].tolist(), list(array))
        self.assertEqual(dset[:].dtype, dci.dtype)

    def test_write_dataset_generic_data_chunk_iterator_with_compression(self):
        array = np.arange(10)
        dci = NumpyArrayGenericDataChunkIterator(array=array)
        wrapped_dci = H5DataIO(
            data=dci,
            compression="gzip",
            compression_opts=5,
            shuffle=True,
            fletcher32=True,
        )
        self.io.write_dataset(self.f, DatasetBuilder("test_dataset", wrapped_dci, attributes={}))
        dset = self.f["test_dataset"]
        self.assertListEqual(dset[:].tolist(), list(array))
        self.assertEqual(dset.compression, "gzip")
        self.assertEqual(dset.compression_opts, 5)
        self.assertEqual(dset.shuffle, True)
        self.assertEqual(dset.fletcher32, True)

    def test_chunk_shape_override_through_wrapper(self):
        array = np.arange(10)
        chunk_shape = (2,)
        dci = NumpyArrayGenericDataChunkIterator(array=array)
        wrapped_dci = H5DataIO(data=dci, chunks=chunk_shape)
        self.io.write_dataset(self.f, DatasetBuilder("test_dataset", wrapped_dci, attributes={}))
        dset = self.f["test_dataset"]
        self.assertListEqual(dset[:].tolist(), list(array))
        self.assertEqual(dset.chunks, chunk_shape)

    def test_pass_through_of_chunk_shape_generic_data_chunk_iterator(self):
        maxshape = (5, 2, 3)
        chunk_shape = (5, 1, 1)
        array = np.arange(np.prod(maxshape)).reshape(maxshape)
        dci = NumpyArrayGenericDataChunkIterator(array=array, chunk_shape=chunk_shape)
        wrapped_dci = H5DataIO(data=dci)
        self.io.write_dataset(self.f, DatasetBuilder("test_dataset", wrapped_dci, attributes={}))
        dset = self.f["test_dataset"]
        self.assertEqual(dset.chunks, chunk_shape)

    #############################################
    #  H5DataIO general
    #############################################
    def test_pass_through_of_maxshape_on_h5dataset(self):
        k = 10
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', np.arange(k), attributes={}))
        dset = H5DataIO(self.f['test_dataset'])
        self.assertEqual(dset.maxshape, (k,))

    def test_warning_on_non_gzip_compression(self):
        # Make sure no warning is issued when using gzip
        with warnings.catch_warnings(record=True) as w:
            dset = H5DataIO(np.arange(30),
                            compression='gzip')
            self.assertEqual(len(w), 0)
            self.assertEqual(dset.io_settings['compression'], 'gzip')
        # Make sure a warning is issued when using szip (even if installed)
        warn_msg = ("szip compression may not be available on all installations of HDF5. Use of gzip is "
                    "recommended to ensure portability of the generated HDF5 files.")
        if "szip" in h5py_filters.encode:
            with self.assertWarnsWith(UserWarning, warn_msg):
                dset = H5DataIO(np.arange(30),
                                compression='szip',
                                compression_opts=('ec', 16))
            self.assertEqual(dset.io_settings['compression'], 'szip')
        else:
            with self.assertRaises(ValueError):
                with self.assertWarnsWith(UserWarning, warn_msg):
                    dset = H5DataIO(np.arange(30),
                                    compression='szip',
                                    compression_opts=('ec', 16))
                self.assertEqual(dset.io_settings['compression'], 'szip')
        # Make sure a warning is issued when using lzf compression
        warn_msg = ("lzf compression may not be available on all installations of HDF5. Use of gzip is "
                    "recommended to ensure portability of the generated HDF5 files.")
        with self.assertWarnsWith(UserWarning, warn_msg):
            dset = H5DataIO(np.arange(30),
                            compression='lzf')
        self.assertEqual(dset.io_settings['compression'], 'lzf')

    def test_error_on_unsupported_compression_filter(self):
        # Make sure gzip does not raise an error
        try:
            H5DataIO(np.arange(30), compression='gzip', compression_opts=5)
        except ValueError:
            self.fail("Using gzip compression raised a ValueError when it should not")
        # Make sure szip raises an error if not installed (or does not raise an error if installed)
        warn_msg = ("szip compression may not be available on all installations of HDF5. Use of gzip is "
                    "recommended to ensure portability of the generated HDF5 files.")
        if "szip" not in h5py_filters.encode:
            with self.assertRaises(ValueError):
                with self.assertWarnsWith(UserWarning, warn_msg):
                    H5DataIO(np.arange(30), compression='szip', compression_opts=('ec', 16))
        else:
            try:
                with self.assertWarnsWith(UserWarning, warn_msg):
                    H5DataIO(np.arange(30), compression='szip', compression_opts=('ec', 16))
            except ValueError:
                self.fail("SZIP is installed but H5DataIO still raises an error")
        # Test error on illegal (i.e., a made-up compressor)
        with self.assertRaises(ValueError):
            warn_msg = ("unknown compression may not be available on all installations of HDF5. Use of gzip is "
                        "recommended to ensure portability of the generated HDF5 files.")
            with self.assertWarnsWith(UserWarning, warn_msg):
                H5DataIO(np.arange(30), compression="unknown")
        # Make sure passing int compression filter raise an error if not installed
        if not h5py_filters.h5z.filter_avail(h5py_filters.h5z.FILTER_MAX):
            with self.assertRaises(ValueError):
                warn_msg = ("%i compression may not be available on all installations of HDF5. Use of gzip is "
                            "recommended to ensure portability of the generated HDF5 files."
                            % h5py_filters.h5z.FILTER_MAX)
                with self.assertWarnsWith(UserWarning, warn_msg):
                    H5DataIO(np.arange(30), compression=h5py_filters.h5z.FILTER_MAX, allow_plugin_filters=True)
        # Make sure available int compression filters raise an error without passing allow_plugin_filters=True
        with self.assertRaises(ValueError):
            H5DataIO(np.arange(30), compression=h5py_filters.h5z.FILTER_DEFLATE)

    def test_value_error_on_incompatible_compression_opts(self):
        # Make sure we warn when gzip with szip compression options is used
        with self.assertRaises(ValueError):
            H5DataIO(np.arange(30), compression='gzip', compression_opts=('ec', 16))
        # Make sure we warn if gzip with a too high aggression is used
        with self.assertRaises(ValueError):
            H5DataIO(np.arange(30), compression='gzip', compression_opts=100)
        # Make sure we warn if lzf with gzip compression option is used
        with self.assertRaises(ValueError):
            H5DataIO(np.arange(30), compression='lzf', compression_opts=5)
        # Make sure we warn if lzf with szip compression option is used
        with self.assertRaises(ValueError):
            H5DataIO(np.arange(30), compression='lzf', compression_opts=('ec', 16))
        # Make sure we warn if szip with gzip compression option is used
        with self.assertRaises(ValueError):
            H5DataIO(np.arange(30), compression='szip', compression_opts=4)
        # Make sure szip raises a ValueError if bad options are used (odd compression option)
        with self.assertRaises(ValueError):
            H5DataIO(np.arange(30), compression='szip', compression_opts=('ec', 3))
        # Make sure szip raises a ValueError if bad options are used (bad methods)
        with self.assertRaises(ValueError):
            H5DataIO(np.arange(30), compression='szip', compression_opts=('bad_method', 16))

    def test_warning_on_linking_of_regular_array(self):
        msg = "link_data parameter in H5DataIO will be ignored"
        with self.assertWarnsWith(UserWarning, msg):
            dset = H5DataIO(np.arange(30),
                            link_data=True)
            self.assertEqual(dset.link_data, False)

    def test_warning_on_setting_io_options_on_h5dataset_input(self):
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', np.arange(10), attributes={}))
        msg = "maxshape in H5DataIO will be ignored with H5DataIO.data being an HDF5 dataset"
        with self.assertWarnsWith(UserWarning, msg):
            H5DataIO(self.f['test_dataset'],
                     compression='gzip',
                     compression_opts=4,
                     fletcher32=True,
                     shuffle=True,
                     maxshape=(10, 20),
                     chunks=(10,),
                     fillvalue=100)

    def test_h5dataio_array_conversion_numpy(self):
        # Test that H5DataIO.__array__ is working when wrapping an ndarray
        test_speed = np.array([10., 20.])
        data = H5DataIO((test_speed))
        self.assertTrue(np.all(np.isfinite(data)))  # Force call of H5DataIO.__array__

    def test_h5dataio_array_conversion_list(self):
        # Test that H5DataIO.__array__ is working when wrapping a python list
        test_speed = [10., 20.]
        data = H5DataIO(test_speed)
        self.assertTrue(np.all(np.isfinite(data)))  # Force call of H5DataIO.__array__

    def test_h5dataio_array_conversion_datachunkiterator(self):
        # Test that H5DataIO.__array__ is working when wrapping a python list
        test_speed = DataChunkIterator(data=[10., 20.])
        data = H5DataIO(test_speed)
        with self.assertRaises(NotImplementedError):
            np.isfinite(data)  # Force call of H5DataIO.__array__

    #############################################
    #  Copy/Link h5py.Dataset object
    #############################################
    def test_link_h5py_dataset_input(self):
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', np.arange(10), attributes={}))
        self.io.write_dataset(self.f, DatasetBuilder('test_softlink', self.f['test_dataset'], attributes={}))
        self.assertTrue(isinstance(self.f.get('test_softlink', getlink=True), SoftLink))

    def test_copy_h5py_dataset_input(self):
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', np.arange(10), attributes={}))
        self.io.write_dataset(self.f,
                              DatasetBuilder('test_copy', self.f['test_dataset'], attributes={}),
                              link_data=False)
        self.assertTrue(isinstance(self.f.get('test_copy', getlink=True), HardLink))
        self.assertListEqual(self.f['test_dataset'][:].tolist(),
                             self.f['test_copy'][:].tolist())

    def test_link_h5py_dataset_h5dataio_input(self):
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', np.arange(10), attributes={}))
        self.io.write_dataset(self.f, DatasetBuilder('test_softlink',
                                                     H5DataIO(data=self.f['test_dataset'],
                                                              link_data=True),
                                                     attributes={}))
        self.assertTrue(isinstance(self.f.get('test_softlink', getlink=True), SoftLink))

    def test_copy_h5py_dataset_h5dataio_input(self):
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', np.arange(10), attributes={}))
        self.io.write_dataset(self.f,
                              DatasetBuilder('test_copy',
                                             H5DataIO(data=self.f['test_dataset'],
                                                      link_data=False),  # Force dataset copy
                                             attributes={}))  # Make sure the default behavior is set to link the data
        self.assertTrue(isinstance(self.f.get('test_copy', getlink=True), HardLink))
        self.assertListEqual(self.f['test_dataset'][:].tolist(),
                             self.f['test_copy'][:].tolist())

    def test_list_fill_empty(self):
        dset = self.io.__list_fill__(self.f, 'empty_dataset', [], options={'dtype': int, 'io_settings': {}})
        self.assertTupleEqual(dset.shape, (0,))

    def test_list_fill_empty_no_dtype(self):
        with self.assertRaisesRegex(Exception, r"cannot add \S+ to [/\S]+ - could not determine type"):
            self.io.__list_fill__(self.f, 'empty_dataset', [])

    def test_read_str(self):
        a = ['a', 'bb', 'ccc', 'dddd', 'e']
        attr = 'foobar'
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', a, attributes={'test_attr': attr}, dtype='text'))
        self.io.close()
        with HDF5IO(self.path, 'r') as io:
            bldr = io.read_builder()
            np.array_equal(bldr['test_dataset'].data[:], ['a', 'bb', 'ccc', 'dddd', 'e'])
            np.array_equal(bldr['test_dataset'].attributes['test_attr'], attr)
            if H5PY_3:
                self.assertEqual(str(bldr['test_dataset'].data),
                                 '<StrDataset for HDF5 dataset "test_dataset": shape (5,), type "|O">')
            else:
                self.assertEqual(str(bldr['test_dataset'].data),
                                 '<HDF5 dataset "test_dataset": shape (5,), type "|O">')

    def test_read_scalar_compound(self):
        cmpd_dtype = np.dtype([('x', np.int32), ('y', np.float64)])
        a = np.array((1, 0.1), dtype=cmpd_dtype)
        self.io.write_dataset(self.f, DatasetBuilder('test_dataset', a,
                                                     dtype=[DtypeSpec('x', doc='x', dtype='int32'),
                                                            DtypeSpec('y', doc='y', dtype='float64')]))
        self.io.close()
        with HDF5IO(self.path, 'r') as io:
            bldr = io.read_builder()
            np.testing.assert_array_equal(bldr['test_dataset'].data[()], a)

    def test_read_scalar_dataset_reference(self):
        target = DatasetBuilder('target', np.arange(3, dtype=np.int64))
        root = GroupBuilder(
            'root',
            datasets={
                'target': target,
                'ref': DatasetBuilder('ref', ReferenceBuilder(target), dtype='object'),
            },
        )
        self.io.close()
        with HDF5IO(self.path, mode='w') as io:
            io.write_builder(root)

        with HDF5IO(self.path, mode='r') as io:
            bldr = io.read_builder()

        ref = bldr['ref']
        self.assertIsInstance(ref.data, ReferenceBuilder)
        self.assertIs(ref.data.builder, bldr['target'])
        self.assertEqual(ref.dtype, 'object')

    def test_read_scalar_group_reference(self):
        target = GroupBuilder('target_group')
        root = GroupBuilder(
            'root',
            groups={'target_group': target},
            datasets={
                'ref': DatasetBuilder('ref', ReferenceBuilder(target), dtype='object'),
            },
        )
        self.io.close()
        with HDF5IO(self.path, mode='w') as io:
            io.write_builder(root)

        with HDF5IO(self.path, mode='r') as io:
            bldr = io.read_builder()

        ref = bldr['ref']
        self.assertIsInstance(ref.data, ReferenceBuilder)
        self.assertIs(ref.data.builder, bldr['target_group'])
        self.assertEqual(ref.dtype, 'object')

    def test_read_scalar_references_reuse_target_builder(self):
        target = DatasetBuilder('target', np.arange(3, dtype=np.int64))
        root = GroupBuilder(
            'root',
            datasets={
                'target': target,
                'ref1': DatasetBuilder('ref1', ReferenceBuilder(target), dtype='object'),
                'ref2': DatasetBuilder('ref2', ReferenceBuilder(target), dtype='object'),
            },
        )
        self.io.close()
        with HDF5IO(self.path, mode='w') as io:
            io.write_builder(root)

        with HDF5IO(self.path, mode='r') as io:
            bldr = io.read_builder()

        self.assertIs(bldr['ref1'].data.builder, bldr['target'])
        self.assertIs(bldr['ref2'].data.builder, bldr['target'])

    def test_read_scalar_region_reference_is_unsupported(self):
        self.io.close()
        with h5py.File(self.path, mode='w') as file:
            root = file.create_group('root')
            target = root.create_dataset('target', data=np.arange(4, dtype=np.int64))
            region_ref = root.create_dataset(
                'region_ref', shape=(), dtype=h5py.special_dtype(ref=h5py.RegionReference)
            )
            region_ref[()] = target.regionref[1:3]

        with HDF5IO(self.path, mode='r') as io:
            with self.assertRaisesRegex(UnsupportedOperation, 'region references'):
                io.read_builder()


class TestRoundTrip(TestCase):

    def setUp(self):
        self.manager = get_foo_buildmanager()
        self.path = get_temp_filepath()

    def tearDown(self):
        if os.path.exists(self.path):
            os.remove(self.path)

    def test_roundtrip_basic(self):
        # Setup all the data we need
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.path, manager=self.manager, mode='w') as io:
            io.write(foofile)

        with HDF5IO(self.path, manager=self.manager, mode='r') as io:
            read_foofile = io.read()
            self.assertListEqual(foofile.buckets['bucket1'].foos['foo1'].my_data,
                                 read_foofile.buckets['bucket1'].foos['foo1'].my_data[:].tolist())

    def test_roundtrip_basic_append(self):
        # Foo.my_data is an anonymous (untyped) dataset, so the default `expandable` list does
        # not cover it. Wrap its data in H5DataIO with an explicit maxshape to make it expandable.
        foo1 = Foo('foo1', H5DataIO(data=[1, 2, 3, 4, 5], maxshape=(None,)), "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.path, manager=self.manager, mode='w') as io:
            io.write(foofile)

        with h5py.File(self.path, 'r') as f:
            self.assertEqual(f['buckets/bucket1/foo_holder/foo1/my_data'].maxshape, (None,))

        with HDF5IO(self.path, manager=self.manager, mode='a') as io:
            read_foofile = io.read()
            data = read_foofile.buckets['bucket1'].foos['foo1'].my_data
            shape = list(data.shape)
            shape[0] += 1
            data.resize(shape)
            data[-1] = 6
            self.assertListEqual(read_foofile.buckets['bucket1'].foos['foo1'].my_data[:].tolist(),
                                 [1, 2, 3, 4, 5, 6])


    def test_roundtrip_empty_dataset(self):
        foo1 = Foo('foo1', [], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.path, manager=self.manager, mode='w') as io:
            io.write(foofile)

        with HDF5IO(self.path, manager=self.manager, mode='r') as io:
            read_foofile = io.read()
            self.assertListEqual([], read_foofile.buckets['bucket1'].foos['foo1'].my_data[:].tolist())

    def test_roundtrip_empty_group(self):
        foobucket = FooBucket('bucket1', [])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.path, manager=self.manager, mode='w') as io:
            io.write(foofile)

        with HDF5IO(self.path, manager=self.manager, mode='r') as io:
            read_foofile = io.read()
            self.assertDictEqual({}, read_foofile.buckets['bucket1'].foos)

    def test_roundtrip_pathlib_path(self):
        pathlib_path = Path(self.path)
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile([foobucket])

        with HDF5IO(pathlib_path, manager=self.manager, mode='w') as io:
            io.write(foofile)

        with HDF5IO(pathlib_path, manager=self.manager, mode='r') as io:
            read_foofile = io.read()
            self.assertListEqual(foofile.buckets['bucket1'].foos['foo1'].my_data,
                                 read_foofile.buckets['bucket1'].foos['foo1'].my_data[:].tolist())

    @unittest.skipIf(not LINKML_INSTALLED, "optional LinkML module is not installed")
    def test_roundtrip_TermSetWrapper_dataset(self):
        terms = TermSet(term_schema_path='tests/unit/example_test_term_set.yaml')
        foo = Foo(name="species", attr1='attr1', attr2=0,
                  my_data=TermSetWrapper(value=['Homo sapiens', 'Mus musculus'],
                                                         termset=terms))

        foobucket = FooBucket('bucket1', [foo])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.path, manager=get_foo_buildmanager("text"), mode='w', herd_path='./HERD.zip') as io:
            io.write(foofile)

        with HDF5IO(self.path, manager=get_foo_buildmanager("text"), mode='r') as io:
            read_foofile = io.read()
            self.assertListEqual(foofile.buckets['bucket1'].foos['species'].my_data.value,
                                 read_foofile.buckets['bucket1'].foos['species'].my_data[:].tolist())
        remove_test_file('./HERD.zip')

    @unittest.skipIf(not LINKML_INSTALLED, "optional LinkML module is not installed")
    def test_roundtrip_TermSetWrapper_attribute(self):
        terms = TermSet(term_schema_path='tests/unit/example_test_term_set.yaml')
        foo = Foo(name="species", attr1=TermSetWrapper(value='Homo sapiens', termset=terms),
                  attr2=0, my_data=[1,2,3])
        foobucket = FooBucket('bucket1', [foo])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.path, manager=self.manager, mode='w', herd_path='./HERD.zip') as io:
            io.write(foofile)

        with HDF5IO(self.path, manager=self.manager, mode='r') as io:
            read_foofile = io.read()
            self.assertEqual(foofile.buckets['bucket1'].foos['species'].attr1.value,
                             read_foofile.buckets['bucket1'].foos['species'].attr1)
            remove_test_file('./HERD.zip')


class TestHDF5IO(TestCase):

    def setUp(self):
        self.manager = get_foo_buildmanager()
        self.path = get_temp_filepath()

        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        self.foofile = FooFile(buckets=[foobucket])

        self.file_obj = None

    def tearDown(self):
        if os.path.exists(self.path):
            os.remove(self.path)

        if self.file_obj is not None:
            fn = self.file_obj.filename
            self.file_obj.close()
            if os.path.exists(fn):
                os.remove(fn)

    def test_constructor(self):
        with HDF5IO(self.path, manager=self.manager, mode='w') as io:
            self.assertEqual(io.manager, self.manager)
            self.assertEqual(io.source, self.path)

    def test_is_open_true(self):
        """Test that is_open returns True when the file is open."""
        with HDF5IO(self.path, manager=self.manager, mode='w') as io:
            self.assertTrue(io.is_open())

    def test_is_open_false_after_close(self):
        """Test that is_open returns False after the file is closed."""
        io = HDF5IO(self.path, manager=self.manager, mode='w')
        io.close()
        self.assertFalse(io.is_open())

    def test_is_open_false_before_open(self):
        """Test that is_open returns False before the file is opened."""
        io = HDF5IO(self.path, manager=self.manager, mode='w')
        io.close()
        io._HDF5IO__file = None
        self.assertFalse(io.is_open())

    def test_delete_with_incomplete_construction_missing_file(self):
        """
        Here we test what happens when `close` is called before `HDF5IO.__init__` has
        been completed. In this case, self.__file is missing.
        """
        class MyHDF5IO(HDF5IO):
            def __init__(self):
                self.__open_links = []
                raise ValueError("interrupt before HDF5IO.__file is initialized")

        with self.assertRaisesWith(exc_type=ValueError, exc_msg="interrupt before HDF5IO.__file is initialized"):
            with MyHDF5IO() as _:
                pass

    def test_delete_with_incomplete_construction_missing_open_files(self):
        """
        Here we test what happens when `close` is called before `HDF5IO.__init__` has
        been completed. In this case, self.__open_files is missing.
        """
        class MyHDF5IO(HDF5IO):
            def __init__(self):
                self.__file = None
                raise ValueError("interrupt before HDF5IO.__open_files is initialized")

        with self.assertRaisesWith(exc_type=ValueError, exc_msg="interrupt before HDF5IO.__open_files is initialized"):
            with MyHDF5IO() as _:
                pass

    def test_set_file_mismatch(self):
        self.file_obj = File(get_temp_filepath(), 'w')
        err_msg = ("You argued '%s' as this object's path, but supplied a file with filename: %s"
                   % (self.path, self.file_obj.filename))
        with self.assertRaisesWith(ValueError, err_msg):
            HDF5IO(self.path, manager=self.manager, mode='w', file=self.file_obj)

    def test_pathlib_path(self):
        pathlib_path = Path(self.path)
        with HDF5IO(pathlib_path, mode='w') as io:
            self.assertEqual(io.source, self.path)

    def test_path_or_file(self):
        with self.assertRaisesWith(ValueError, "Either the 'path' or 'file' argument must be supplied."):
            HDF5IO()


class TestCacheSpec(TestCase):

    def setUp(self):
        self.manager = get_foo_buildmanager()
        self.path = get_temp_filepath()

    def tearDown(self):
        if os.path.exists(self.path):
            os.remove(self.path)

    def test_cache_spec(self):
        foo1 = Foo('foo1', [0, 1, 2, 3, 4], "I am foo1", 17, 3.14)
        foo2 = Foo('foo2', [5, 6, 7, 8, 9], "I am foo2", 34, 6.28)
        foobucket = FooBucket('bucket1', [foo1, foo2])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.path, manager=self.manager, mode='w') as io:
            io.write(foofile)

            ns_catalog = NamespaceCatalog()
            HDF5IO.load_namespaces(ns_catalog, self.path)
            self.assertEqual(ns_catalog.namespaces, (CORE_NAMESPACE,))
            source_types = CacheSpecTestHelper.get_types(io.manager.namespace_catalog)
            read_types = CacheSpecTestHelper.get_types(ns_catalog)
            self.assertSetEqual(source_types, read_types)


class TestNoCacheSpec(TestCase):

    def setUp(self):
        self.manager = get_foo_buildmanager()
        self.path = get_temp_filepath()

    def tearDown(self):
        if os.path.exists(self.path):
            os.remove(self.path)

    def test_no_cache_spec(self):
        # Setup all the data we need
        foo1 = Foo('foo1', [0, 1, 2, 3, 4], "I am foo1", 17, 3.14)
        foo2 = Foo('foo2', [5, 6, 7, 8, 9], "I am foo2", 34, 6.28)
        foobucket = FooBucket('bucket1', [foo1, foo2])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.path, manager=self.manager, mode='w') as io:
            io.write(foofile, cache_spec=False)

        with File(self.path, 'r') as f:
            self.assertNotIn('specifications', f)


class TestHERDIO(TestCase):

    def setUp(self):
        self.manager = get_foo_buildmanager()
        self.path = get_temp_filepath()

        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        self.foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.path, manager=self.manager, mode='w') as io:
            io.write(self.foofile)

    def remove_er_files(self):
        remove_test_file('./entities.tsv')
        remove_test_file('./entity_keys.tsv')
        remove_test_file('./objects.tsv')
        remove_test_file('./object_keys.tsv')
        remove_test_file('./keys.tsv')
        remove_test_file('./files.tsv')
        remove_test_file('./HERD.zip')

    def child_tsv(self, herd):
        for child in herd.children:
            df = child.to_dataframe()
            df.to_csv('./'+child.name+'.tsv', sep='\t', index=False)

    def zip_child(self, zip_file):
        files = glob('*.tsv')
        with zipfile.ZipFile(zip_file, 'w') as zipF:
          for file in files:
              zipF.write(file)

    def test_io_read_herd(self):
        er = HERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        data.parent = self.foofile
        er.add_ref(container=data,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')
        er.to_zip(path='./HERD.zip')
        with HDF5IO(self.path, manager=self.manager, mode='r', herd_path='./HERD.zip') as io:
            container = io.read()
            self.assertIsInstance(io.herd, HERD)
            self.assertIsInstance(container.external_resources, HERD)
        self.remove_er_files()

    def test_io_read_herd_file_warn(self):
        er = HERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        data.parent = self.foofile
        er.add_ref(container=data,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')
        er.to_zip(path='./HERD.zip')

        with HDF5IO(self.path, manager=self.manager, mode='r', herd_path='wrong_path') as io:
            with self.assertWarns(Warning):
                io.read()

        self.remove_er_files()

    def test_io_read_herd_value_warn(self):
        er = HERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        data.parent = self.foofile
        er.add_ref(container=data,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')
        er.to_zip(path='./HERD.zip')

        self.child_tsv(herd=er)

        df = er.entities.to_dataframe()
        df.loc[0, 'keys_idx'] = 10  # Change key_ix 0 to 10
        df.to_csv('./entities.tsv', sep='\t', index=False)

        self.zip_child(zip_file='HERD.zip')
        with HDF5IO(self.path, manager=self.manager, mode='r', herd_path='./HERD.zip') as io:
            with self.assertWarns(Warning):
                io.read()

        self.remove_er_files()

    @unittest.skipIf(not LINKML_INSTALLED, "optional LinkML module is not installed")
    def test_io_write_extend_herd(self):
        """
        Test the optional write of HERD with extending an existing HERD instance.
        """
        terms = TermSet(term_schema_path='tests/unit/example_test_term_set.yaml')
        foo = Foo(name="species", attr1='attr1', attr2=0,
                  my_data=TermSetWrapper(value=['Homo sapiens'],
                                                         termset=terms))

        foobucket = FooBucket('bucket1', [foo])
        foofile = FooFile(buckets=[foobucket])

        er = HERD(type_map=self.manager.type_map)
        er.add_ref(container=foofile,
                   key='special',
                   entity_id="id11",
                   entity_uri='url11')

        with HDF5IO(self.path, manager=get_foo_buildmanager("text"), mode='w', herd_path='./HERD.zip') as io:
            io.write(foofile, herd=er)

        with HDF5IO(self.path, manager=get_foo_buildmanager("text"), mode='r', herd_path='./HERD.zip') as io:
            read_foofile = io.read()
            read_herd = io.herd

            self.assertListEqual(foofile.buckets['bucket1'].foos['species'].my_data.value,
                                 read_foofile.buckets['bucket1'].foos['species'].my_data[:].tolist())

            self.assertEqual(read_herd.keys.data, [('special',), ('Homo sapiens',)])
            self.assertEqual(read_herd.entities.data[0], ('id11', 'url11'))
            self.assertEqual(read_herd.entities.data[1], ('NCBITaxon:9606',
            'https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?mode=Info&id=9606'))
            self.assertEqual(read_herd.objects.data[0],
            (0, read_foofile.object_id, 'FooFile', '', ''))

        self.remove_er_files()

    def test_write_herd_as_child(self):
        """Test writing and reading HERD as a child group of a
        SimpleMultiContainer so that the Data is written and the
        link from HERD to the data can be verified."""

        class _HERDManagerContainer(SimpleMultiContainer, HERDManager):
            __fields__ = (
                {'name': 'external_resources', 'child': True, 'required_name': 'external_resources'},
            )

        species = Data(name='species', data=['Homo sapiens'])
        herd = HERD()
        container = _HERDManagerContainer(name='root', containers=[species, herd])

        container.external_resources = herd
        herd.add_ref(
            container=species,
            key='Homo sapiens',
            entity_id='NCBI:9606',
            entity_uri='https://example.com',
        )

        path = get_temp_filepath()
        try:
            with get_hdf5io(path=path, mode='w') as io:
                io.write(container)

            with get_hdf5io(path=path, mode='r') as io:
                read_container = io.read()
                read_herd = read_container.get_container('external_resources')
                self.assertIsInstance(read_herd, HERD)
                read_keys = read_herd.keys[:]
                self.assertEqual(read_keys.shape, (1,))
                self.assertEqual(read_keys[0][0], 'Homo sapiens')

                read_objects = read_herd.objects[:]
                self.assertEqual(read_objects.shape, (1,))
                self.assertEqual(read_objects[0][1], species.object_id)
        finally:
            remove_test_file(path)


class TestMultiWrite(TestCase):

    def setUp(self):
        self.path = get_temp_filepath()
        foo1 = Foo('foo1', [0, 1, 2, 3, 4], "I am foo1", 17, 3.14)
        foo2 = Foo('foo2', [5, 6, 7, 8, 9], "I am foo2", 34, 6.28)
        foobucket = FooBucket('bucket1', [foo1, foo2])
        self.foofile = FooFile(buckets=[foobucket])

    def tearDown(self):
        if os.path.exists(self.path):
            os.remove(self.path)

    def test_double_write_new_manager(self):
        """Test writing to a container in write mode twice using a new manager without changing the container."""
        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode='w') as io:
            io.write(self.foofile)

        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode='w') as io:
            io.write(self.foofile)

        # check that new bucket was written
        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode='r') as io:
            read_foofile = io.read()
            self.assertContainerEqual(read_foofile, self.foofile)

    def test_double_write_same_manager(self):
        """Test writing to a container in write mode twice using the same manager without changing the container."""
        manager = get_foo_buildmanager()
        with HDF5IO(self.path, manager=manager, mode='w') as io:
            io.write(self.foofile)

        with HDF5IO(self.path, manager=manager, mode='w') as io:
            io.write(self.foofile)

        # check that new bucket was written
        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode='r') as io:
            read_foofile = io.read()
            self.assertContainerEqual(read_foofile, self.foofile)

    @unittest.skip('Functionality not yet supported')
    def test_double_append_new_manager(self):
        """Test writing to a container in append mode twice using a new manager without changing the container."""
        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode='a') as io:
            io.write(self.foofile)

        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode='a') as io:
            io.write(self.foofile)

        # check that new bucket was written
        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode='r') as io:
            read_foofile = io.read()
            self.assertContainerEqual(read_foofile, self.foofile)

    @unittest.skip('Functionality not yet supported')
    def test_double_append_same_manager(self):
        """Test writing to a container in append mode twice using the same manager without changing the container."""
        manager = get_foo_buildmanager()
        with HDF5IO(self.path, manager=manager, mode='a') as io:
            io.write(self.foofile)

        with HDF5IO(self.path, manager=manager, mode='a') as io:
            io.write(self.foofile)

        # check that new bucket was written
        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode='r') as io:
            read_foofile = io.read()
            self.assertContainerEqual(read_foofile, self.foofile)

    def test_write_add_write(self):
        """Test writing a container, adding to the in-memory container, then overwriting the same file."""
        manager = get_foo_buildmanager()
        with HDF5IO(self.path, manager=manager, mode='w') as io:
            io.write(self.foofile)

        # append new container to in-memory container
        foo3 = Foo('foo3', [10, 20], "I am foo3", 2, 0.1)
        new_bucket1 = FooBucket('new_bucket1', [foo3])
        self.foofile.add_bucket(new_bucket1)

        # write to same file with same manager, overwriting existing file
        with HDF5IO(self.path, manager=manager, mode='w') as io:
            io.write(self.foofile)

        # check that new bucket was written
        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode='r') as io:
            read_foofile = io.read()
            self.assertEqual(len(read_foofile.buckets), 2)
            self.assertContainerEqual(read_foofile.buckets['new_bucket1'], new_bucket1)

    def test_write_add_append_bucket(self):
        """Test appending a container to a file."""
        manager = get_foo_buildmanager()
        with HDF5IO(self.path, manager=manager, mode='w') as io:
            io.write(self.foofile)

        foo3 = Foo('foo3', [10, 20], "I am foo3", 2, 0.1)
        new_bucket1 = FooBucket('new_bucket1', [foo3])

        # append to same file with same manager, overwriting existing file
        with HDF5IO(self.path, manager=manager, mode='a') as io:
            read_foofile = io.read()
            # append to read container and call write
            read_foofile.add_bucket(new_bucket1)
            io.write(read_foofile)

        # check that new bucket was written
        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode='r') as io:
            read_foofile = io.read()
            self.assertEqual(len(read_foofile.buckets), 2)
            self.assertContainerEqual(read_foofile.buckets['new_bucket1'], new_bucket1)

    def test_write_add_append_double_write(self):
        """Test using the same IO object to append a container to a file twice."""
        manager = get_foo_buildmanager()
        with HDF5IO(self.path, manager=manager, mode='w') as io:
            io.write(self.foofile)

        foo3 = Foo('foo3', [10, 20], "I am foo3", 2, 0.1)
        new_bucket1 = FooBucket('new_bucket1', [foo3])
        foo4 = Foo('foo4', [10, 20], "I am foo4", 2, 0.1)
        new_bucket2 = FooBucket('new_bucket2', [foo4])

        # append to same file with same manager, overwriting existing file
        with HDF5IO(self.path, manager=manager, mode='a') as io:
            read_foofile = io.read()
            # append to read container and call write
            read_foofile.add_bucket(new_bucket1)
            io.write(read_foofile)

            # append to read container again and call write again
            read_foofile.add_bucket(new_bucket2)
            io.write(read_foofile)

        # check that both new buckets were written
        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode='r') as io:
            read_foofile = io.read()
            self.assertEqual(len(read_foofile.buckets), 3)
            self.assertContainerEqual(read_foofile.buckets['new_bucket1'], new_bucket1)
            self.assertContainerEqual(read_foofile.buckets['new_bucket2'], new_bucket2)


class HDF5IOMultiFileTest(TestCase):
    """Tests for h5tools IO tools"""

    def setUp(self):
        numfiles = 3
        self.paths = [get_temp_filepath() for i in range(numfiles)]

        # On Windows h5py cannot truncate an open file in write mode.
        # The temp file will be closed before h5py truncates it
        # and will be removed during the tearDown step.
        self.io = [HDF5IO(i, mode='a', manager=get_foo_buildmanager()) for i in self.paths]
        self.f = [i._file for i in self.io]

    def tearDown(self):
        # Close all the files
        for i in self.io:
            i.close()
            del i
        self.io = None
        self.f = None
        # Make sure the files have been deleted
        for tf in self.paths:
            try:
                os.remove(tf)
            except OSError:
                pass


class TestCloseLinks(TestCase):

    def setUp(self):
        self.path1 = get_temp_filepath()
        self.path2 = get_temp_filepath()

    def tearDown(self):
        if self.path1 is not None and os.path.exists(self.path1):
            os.remove(self.path1)  # linked file may not be closed
        if self.path2 is not None and os.path.exists(self.path2):
            os.remove(self.path2)

    def test_close_linked_files_auto(self):
        """Test closing a file with close_links=True (default).
        """
        # Create the first file
        foo1 = Foo('foo1', [0, 1, 2, 3, 4], "I am foo1", 17, 3.14)
        bucket1 = FooBucket('bucket1', [foo1])
        foofile1 = FooFile(buckets=[bucket1])

        # Write the first file
        with HDF5IO(self.path1, mode='w', manager=get_foo_buildmanager()) as io:
            io.write(foofile1)

        # Create the second file
        manager = get_foo_buildmanager()  # use the same manager for read and write so that links work
        with HDF5IO(self.path1, mode='r', manager=manager) as read_io:
            read_foofile1 = read_io.read()
            foofile2 = FooFile(foo_link=read_foofile1.buckets['bucket1'].foos['foo1'])  # cross-file link

            # Write the second file
            with HDF5IO(self.path2, mode='w', manager=manager) as write_io:
                write_io.write(foofile2)

        with HDF5IO(self.path2, mode='a', manager=get_foo_buildmanager()) as new_io1:
            read_foofile2 = new_io1.read()  # keep reference to container in memory

        self.assertFalse(read_foofile2.foo_link.my_data)

        # should be able to reopen both files
        with HDF5IO(self.path1, mode='a', manager=get_foo_buildmanager()) as new_io3:
            new_io3.read()

    def test_close_linked_files_explicit(self):
        """Test closing a file with close_links=False and calling close_linked_files().
        """
        # Create the first file
        foo1 = Foo('foo1', [0, 1, 2, 3, 4], "I am foo1", 17, 3.14)
        bucket1 = FooBucket('bucket1', [foo1])
        foofile1 = FooFile(buckets=[bucket1])

        # Write the first file
        with HDF5IO(self.path1, mode='w', manager=get_foo_buildmanager()) as io:
            io.write(foofile1)

        # Create the second file
        manager = get_foo_buildmanager()  # use the same manager for read and write so that links work
        with HDF5IO(self.path1, mode='r', manager=manager) as read_io:
            read_foofile1 = read_io.read()
            foofile2 = FooFile(foo_link=read_foofile1.buckets['bucket1'].foos['foo1'])  # cross-file link

            # Write the second file
            with HDF5IO(self.path2, mode='w', manager=manager) as write_io:
                write_io.write(foofile2)

        new_io1 = HDF5IO(self.path2, mode='a', manager=get_foo_buildmanager())
        read_foofile2 = new_io1.read()  # keep reference to container in memory
        new_io1.close(close_links=False)  # do not close the links

        self.assertTrue(read_foofile2.foo_link.my_data)
        new_io1.close_linked_files()
        self.assertFalse(read_foofile2.foo_link.my_data)

        # should be able to reopen both files
        with HDF5IO(self.path1, mode='a', manager=get_foo_buildmanager()) as new_io3:
            new_io3.read()

    def test_close_links_manually_and_close(self):
        """Test closing a file with close_links=False, manually closing open links, and calling close_linked_files().
        """
        # Create the first file
        foo1 = Foo('foo1', [0, 1, 2, 3, 4], "I am foo1", 17, 3.14)
        bucket1 = FooBucket('bucket1', [foo1])
        foofile1 = FooFile(buckets=[bucket1])

        # Write the first file
        with HDF5IO(self.path1, mode='w', manager=get_foo_buildmanager()) as io:
            io.write(foofile1)

        # Create the second file
        manager = get_foo_buildmanager()  # use the same manager for read and write so that links work
        with HDF5IO(self.path1, mode='r', manager=manager) as read_io:
            read_foofile1 = read_io.read()
            foofile2 = FooFile(foo_link=read_foofile1.buckets['bucket1'].foos['foo1'])  # cross-file link

            # Write the second file
            with HDF5IO(self.path2, mode='w', manager=manager) as write_io:
                write_io.write(foofile2)

        new_io1 = HDF5IO(self.path2, mode='a', manager=get_foo_buildmanager())
        read_foofile2 = new_io1.read()  # keep reference to container in memory
        new_io1.close(close_links=False)  # do not close the links

        self.assertTrue(read_foofile2.foo_link.my_data)
        read_foofile2.foo_link.my_data.file.close()  # explicitly close the file from the h5dataset
        self.assertFalse(read_foofile2.foo_link.my_data)
        new_io1.close_linked_files()  # make sure this does not fail because the linked-to file is already closed

    def test_close_linked_files_not_disruptive(self):
        """Test closing a file with close_links=True (default) does not interfere with other open file handles.
        """
        # Create the first file
        foo1 = Foo('foo1', [0, 1, 2, 3, 4], "I am foo1", 17, 3.14)
        bucket1 = FooBucket('bucket1', [foo1])
        foofile1 = FooFile(buckets=[bucket1])

        # Write the first file
        with HDF5IO(self.path1, mode='w', manager=get_foo_buildmanager()) as io:
            io.write(foofile1)

        # Create the second file
        manager = get_foo_buildmanager()  # use the same manager for read and write so that links work
        with HDF5IO(self.path1, mode='r', manager=manager) as read_io:
            read_foofile1 = read_io.read()
            foofile2 = FooFile(foo_link=read_foofile1.buckets['bucket1'].foos['foo1'])  # cross-file link

            # Write the second file
            with HDF5IO(self.path2, mode='w', manager=manager) as write_io:
                write_io.write(foofile2)

        read_io = HDF5IO(self.path1, mode='r', manager=manager)
        read_foofile1 = read_io.read()

        with HDF5IO(self.path2, mode='r', manager=get_foo_buildmanager()) as new_io1:
            new_io1.read()  # keep reference to container in memory

        self.assertTrue(read_io)  # make sure read_io is not closed
        read_io.close()


class HDF5IOInitNoFileTest(TestCase):
    """ Test if file does not exist, init with mode (r, r+) throws error, all others succeed """

    def test_init_no_file_r(self):
        self.path = "test_init_nofile_r.h5"
        with self.assertRaisesWith(UnsupportedOperation,
                                   "Unable to open file %s in 'r' mode. File does not exist." % self.path):
            HDF5IO(self.path, mode='r')

    def test_init_no_file_rplus(self):
        self.path = "test_init_nofile_rplus.h5"
        with self.assertRaisesWith(UnsupportedOperation,
                                   "Unable to open file %s in 'r+' mode. File does not exist." % self.path):
            HDF5IO(self.path, mode='r+')

    def test_init_no_file_ok(self):
        # test that no errors are thrown
        modes = ('w', 'w-', 'x', 'a')
        for m in modes:
            self.path = "test_init_nofile.h5"
            with HDF5IO(self.path, mode=m):
                pass
            if os.path.exists(self.path):
                os.remove(self.path)


class HDF5IOInitFileExistsTest(TestCase):
    """ Test if file exists, init with mode w-/x throws error, all others succeed """

    def setUp(self):
        self.path = get_temp_filepath()
        temp_io = HDF5IO(self.path, mode='w')
        temp_io.close()
        self.io = None

    def tearDown(self):
        if self.io is not None:
            self.io.close()
            del self.io
        if os.path.exists(self.path):
            os.remove(self.path)

    def test_init_wminus_file_exists(self):
        with self.assertRaisesWith(UnsupportedOperation,
                                   "Unable to open file %s in 'w-' mode. File already exists." % self.path):
            self.io = HDF5IO(self.path, mode='w-')

    def test_init_x_file_exists(self):
        with self.assertRaisesWith(UnsupportedOperation,
                                   "Unable to open file %s in 'x' mode. File already exists." % self.path):
            self.io = HDF5IO(self.path, mode='x')

    def test_init_file_exists_ok(self):
        # test that no errors are thrown
        modes = ('r', 'r+', 'w', 'a')
        for m in modes:
            with HDF5IO(self.path, mode=m):
                pass


class HDF5IOReadNoDataTest(TestCase):
    """ Test if file exists and there is no data, read with mode (r, r+, a) throws error """

    def setUp(self):
        self.path = get_temp_filepath()
        temp_io = HDF5IO(self.path, mode='w')
        temp_io.close()
        self.io = None

    def tearDown(self):
        if self.io is not None:
            self.io.close()
            del self.io

        if os.path.exists(self.path):
            os.remove(self.path)

    def test_read_no_data_r(self):
        self.io = HDF5IO(self.path, mode='r')
        with self.assertRaisesWith(UnsupportedOperation,
                                   "Cannot read data from file %s in mode 'r'. There are no values." % self.path):
            self.io.read()

    def test_read_no_data_rplus(self):
        self.io = HDF5IO(self.path, mode='r+')
        with self.assertRaisesWith(UnsupportedOperation,
                                   "Cannot read data from file %s in mode 'r+'. There are no values." % self.path):
            self.io.read()

    def test_read_no_data_a(self):
        self.io = HDF5IO(self.path, mode='a')
        with self.assertRaisesWith(UnsupportedOperation,
                                   "Cannot read data from file %s in mode 'a'. There are no values." % self.path):
            self.io.read()


class HDF5IOReadData(TestCase):
    """ Test if file exists and there is no data, read in mode (r, r+, a) is ok
    and read in mode w throws error
    """

    def setUp(self):
        self.path = get_temp_filepath()
        foo1 = Foo('foo1', [0, 1, 2, 3, 4], "I am foo1", 17, 3.14)
        bucket1 = FooBucket('bucket1', [foo1])
        self.foofile1 = FooFile(buckets=[bucket1])

        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode='w') as temp_io:
            temp_io.write(self.foofile1)
        self.io = None

    def tearDown(self):
        if self.io is not None:
            self.io.close()
            del self.io
        if os.path.exists(self.path):
            os.remove(self.path)

    def test_read_file_ok(self):
        modes = ('r', 'r+', 'a')
        for m in modes:
            with HDF5IO(self.path, manager=get_foo_buildmanager(), mode=m) as io:
                io.read()

    def test_read_file_w(self):
        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode='w') as io:
            with self.assertRaisesWith(UnsupportedOperation,
                                       "Cannot read from file %s in mode 'w'. Please use mode 'r', 'r+', or 'a'."
                                       % self.path):
                read_foofile1 = io.read()
                self.assertListEqual(self.foofile1.buckets['bucket1'].foos['foo1'].my_data,
                                     read_foofile1.buckets['bucket1'].foos['foo1'].my_data[:].tolist())


class HDF5IOReadBuilderClosed(TestCase):
    """Test if file exists but is closed, then read_builder raises an error. """

    def setUp(self):
        self.path = get_temp_filepath()
        temp_io = HDF5IO(self.path, mode='w')
        temp_io.close()
        self.io = None

    def tearDown(self):
        if self.io is not None:
            self.io.close()
            del self.io

        if os.path.exists(self.path):
            os.remove(self.path)

    def test_read_closed(self):
        self.io = HDF5IO(self.path, mode='r')
        self.io.close()
        msg = "Cannot read data from closed HDF5 file '%s'" % self.path
        with self.assertRaisesWith(UnsupportedOperation, msg):
            self.io.read_builder()


class HDF5IOWriteNoFile(TestCase):
    """ Test if file does not exist, write in mode (w, w-, x, a) is ok """

    def setUp(self):
        foo1 = Foo('foo1', [0, 1, 2, 3, 4], "I am foo1", 17, 3.14)
        bucket1 = FooBucket('bucket1', [foo1])
        self.foofile1 = FooFile(buckets=[bucket1])
        self.path = 'test_write_nofile.h5'

    def tearDown(self):
        if os.path.exists(self.path):
            os.remove(self.path)

    def test_write_no_file_w_ok(self):
        self.__write_file('w')

    def test_write_no_file_wminus_ok(self):
        self.__write_file('w-')

    def test_write_no_file_x_ok(self):
        self.__write_file('x')

    def test_write_no_file_a_ok(self):
        self.__write_file('a')

    def __write_file(self, mode):
        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode=mode) as io:
            io.write(self.foofile1)

        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode='r') as io:
            read_foofile = io.read()
            self.assertListEqual(self.foofile1.buckets['bucket1'].foos['foo1'].my_data,
                                 read_foofile.buckets['bucket1'].foos['foo1'].my_data[:].tolist())


class HDF5IOWriteFileExists(TestCase):
    """ Test if file exists, write in mode (r+, w, a) is ok and write in mode r throws error """

    def setUp(self):
        self.path = get_temp_filepath()

        foo1 = Foo('foo1', [0, 1, 2, 3, 4], "I am foo1", 17, 3.14)
        bucket1 = FooBucket('bucket1', [foo1])
        self.foofile1 = FooFile(buckets=[bucket1])

        foo2 = Foo('foo2', [0, 1, 2, 3, 4], "I am foo2", 17, 3.14)
        bucket2 = FooBucket('bucket2', [foo2])
        self.foofile2 = FooFile(buckets=[bucket2])

        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode='w') as io:
            io.write(self.foofile1)
        self.io = None

    def tearDown(self):
        if self.io is not None:
            self.io.close()
            del self.io
        if os.path.exists(self.path):
            os.remove(self.path)

    def test_write_rplus(self):
        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode='r+') as io:
            # even though foofile1 and foofile2 have different names, writing a
            # root object into a file that already has a root object, in r+ mode
            # should throw an error
            with self.assertRaisesRegex(ValueError, ".*(name already exists)"):
                io.write(self.foofile2)

    def test_write_a(self):
        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode='a') as io:
            # even though foofile1 and foofile2 have different names, writing a
            # root object into a file that already has a root object, in a mode
            # should throw an error
            with self.assertRaisesRegex(ValueError, ".*(name already exists)"):
                io.write(self.foofile2)

    def test_write_w(self):
        # mode 'w' should overwrite contents of file
        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode='w') as io:
            io.write(self.foofile2)

        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode='r') as io:
            read_foofile = io.read()
            self.assertListEqual(self.foofile2.buckets['bucket2'].foos['foo2'].my_data,
                                 read_foofile.buckets['bucket2'].foos['foo2'].my_data[:].tolist())

    def test_write_r(self):
        with HDF5IO(self.path, manager=get_foo_buildmanager(), mode='r') as io:
            with self.assertRaisesWith(UnsupportedOperation,
                                       ("Cannot write to file %s in mode 'r'. "
                                        "Please use mode 'r+', 'w', 'w-', 'x', or 'a'") % self.path):
                io.write(self.foofile2)


class TestWritten(TestCase):

    def setUp(self):
        self.manager = get_foo_buildmanager()
        self.path = get_temp_filepath()
        foo1 = Foo('foo1', [0, 1, 2, 3, 4], "I am foo1", 17, 3.14)
        foo2 = Foo('foo2', [5, 6, 7, 8, 9], "I am foo2", 34, 6.28)
        foobucket = FooBucket('bucket1', [foo1, foo2])
        self.foofile = FooFile(buckets=[foobucket])

    def tearDown(self):
        if os.path.exists(self.path):
            os.remove(self.path)

    def test_set_written_on_write(self):
        """Test that write_builder changes the written flag of the builder and its children from False to True."""
        with HDF5IO(self.path, manager=self.manager, mode='w') as io:
            builder = self.manager.build(container=self.foofile, source=self.path)
            self.assertFalse(io.get_written(builder))
            self._check_written_children(io, builder, False)
            io.write_builder(builder)
            self.assertTrue(io.get_written(builder))
            self._check_written_children(io, builder, True)

    def _check_written_children(self, io, builder, val):
        """Test whether the io object has the written flag of the child builders set to val."""
        for group_bldr in builder.groups.values():
            self.assertEqual(io.get_written(group_bldr), val)
            self._check_written_children(io, group_bldr, val)
        for dset_bldr in builder.datasets.values():
            self.assertEqual(io.get_written(dset_bldr), val)
        for link_bldr in builder.links.values():
            self.assertEqual(io.get_written(link_bldr), val)


class H5DataIOValid(TestCase):

    def setUp(self):
        self.paths = [get_temp_filepath(), ]

        self.foo1 = Foo('foo1', H5DataIO([1, 2, 3, 4, 5]), "I am foo1", 17, 3.14)
        bucket1 = FooBucket('bucket1', [self.foo1])
        foofile1 = FooFile(buckets=[bucket1])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as io:
            io.write(foofile1)

    def tearDown(self):
        for path in self.paths:
            if os.path.exists(path):
                os.remove(path)

    def test_valid(self):
        self.assertTrue(self.foo1.my_data.valid)

    def test_read_valid(self):
        """Test that h5py.H5Dataset.id.valid works as expected"""
        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as io:
            read_foofile1 = io.read()
            self.assertTrue(read_foofile1.buckets['bucket1'].foos['foo1'].my_data.id.valid)

        self.assertFalse(read_foofile1.buckets['bucket1'].foos['foo1'].my_data.id.valid)

    def test_link(self):
        """Test that wrapping of linked data within H5DataIO """
        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as io:
            read_foofile1 = io.read()

            self.foo2 = Foo('foo2', H5DataIO(data=read_foofile1.buckets['bucket1'].foos['foo1'].my_data),
                            "I am foo2", 17, 3.14)
            bucket2 = FooBucket('bucket2', [self.foo2])
            foofile2 = FooFile(buckets=[bucket2])

            self.paths.append(get_temp_filepath())

            with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='w') as io:
                io.write(foofile2)

            self.assertTrue(self.foo2.my_data.valid)  # test valid
            self.assertEqual(len(self.foo2.my_data), 5)  # test len
            self.assertEqual(self.foo2.my_data.shape, (5,))  # test getattr with shape
            np.testing.assert_array_equal(self.foo2.my_data, [1, 2, 3, 4, 5])  # test array conversion

            # test loop through iterable
            match = [1, 2, 3, 4, 5]
            for (i, j) in zip(self.foo2.my_data, match):
                self.assertEqual(i, j)

            # test iterator
            my_iter = iter(self.foo2.my_data)
            self.assertEqual(next(my_iter), 1)

        # foo2.my_data dataset is now closed
        self.assertFalse(self.foo2.my_data.valid)

        with self.assertRaisesWith(InvalidDataIOError, "Cannot get length of data. Data is not valid."):
            len(self.foo2.my_data)

        with self.assertRaisesWith(InvalidDataIOError, "Cannot get attribute 'shape' of data. Data is not valid."):
            self.foo2.my_data.shape

        with self.assertRaisesWith(InvalidDataIOError, "Cannot convert data to array. Data is not valid."):
            np.array(self.foo2.my_data)

        with self.assertRaisesWith(InvalidDataIOError, "Cannot iterate on data. Data is not valid."):
            for i in self.foo2.my_data:
                pass

        with self.assertRaisesWith(InvalidDataIOError, "Cannot iterate on data. Data is not valid."):
            iter(self.foo2.my_data)

        # re-open the file with the data linking to other file (still closed)
        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='r') as io:
            read_foofile2 = io.read()
            read_foo2 = read_foofile2.buckets['bucket2'].foos['foo2']

            # note that read_foo2 dataset does not have an attribute 'valid'
            self.assertEqual(len(read_foo2.my_data), 5)  # test len
            self.assertEqual(read_foo2.my_data.shape, (5,))  # test getattr with shape
            self.assertTrue(np.array_equal(np.array(read_foo2.my_data), [1, 2, 3, 4, 5]))  # test array conversion

            # test loop through iterable
            match = [1, 2, 3, 4, 5]
            for (i, j) in zip(read_foo2.my_data, match):
                self.assertEqual(i, j)

            # test iterator
            my_iter = iter(read_foo2.my_data)
            self.assertEqual(next(my_iter), 1)


class TestReadLink(TestCase):

    def setUp(self):
        self.target_path = get_temp_filepath()
        self.link_path = get_temp_filepath()
        root1 = GroupBuilder(name='root')
        subgroup = GroupBuilder(name='test_group')
        root1.set_group(subgroup)
        dataset = DatasetBuilder('test_dataset', data=[1, 2, 3, 4])
        subgroup.set_dataset(dataset)

        root2 = GroupBuilder(name='root')
        link_group = LinkBuilder(subgroup, 'link_to_test_group')
        root2.set_link(link_group)
        link_dataset = LinkBuilder(dataset, 'link_to_test_dataset')
        root2.set_link(link_dataset)

        with HDF5IO(self.target_path, manager=get_foo_buildmanager(), mode='w') as io:
            io.write_builder(root1)
        root1.source = self.target_path

        with HDF5IO(self.link_path, manager=get_foo_buildmanager(), mode='w') as io:
            io.write_builder(root2)
        root2.source = self.link_path
        self.ios = []

    def tearDown(self):
        if os.path.exists(self.target_path):
            os.remove(self.target_path)
        if os.path.exists(self.link_path):
            os.remove(self.link_path)

    def test_set_link_loc(self):
        """
        Test that Builder location is set when it is read as a link
        """
        read_io = HDF5IO(self.link_path, manager=get_foo_buildmanager(), mode='r')
        self.ios.append(read_io)  # store IO object for closing in tearDown
        bldr = read_io.read_builder()
        self.assertEqual(bldr['link_to_test_group'].builder.location, '/')
        self.assertEqual(bldr['link_to_test_dataset'].builder.location, '/test_group')
        read_io.close()

    def test_link_to_link(self):
        """
        Test that link to link gets written and read properly
        """
        link_to_link_path = get_temp_filepath()
        read_io1 = HDF5IO(self.link_path, manager=get_foo_buildmanager(), mode='r')
        self.ios.append(read_io1)  # store IO object for closing in tearDown
        bldr1 = read_io1.read_builder()
        root3 = GroupBuilder(name='root')

        link = LinkBuilder(bldr1['link_to_test_group'].builder, 'link_to_link')
        root3.set_link(link)
        root3.set_link(LinkBuilder(bldr1['link_to_test_group'].builder, 'link_to_link'))
        with HDF5IO(link_to_link_path, manager=get_foo_buildmanager(), mode='w') as io:
            io.write_builder(root3)
        read_io1.close()

        read_io2 = HDF5IO(link_to_link_path, manager=get_foo_buildmanager(), mode='r')
        self.ios.append(read_io2)
        bldr2 = read_io2.read_builder()
        self.assertEqual(bldr2['link_to_link'].builder.source, self.target_path)
        read_io2.close()

    def test_broken_link(self):
        """Test that opening a file with a broken link raises a warning but is still readable."""
        os.remove(self.target_path)
        with self.assertWarnsWith(BrokenLinkWarning, 'Path to Group altered/broken at /link_to_test_group'):
            with HDF5IO(self.link_path, manager=get_foo_buildmanager(), mode='r') as read_io:
                bldr = read_io.read_builder()
                self.assertDictEqual(bldr.links, {})

    def test_broken_linked_data(self):
        """Test that opening a file with a broken link raises a warning but is still readable."""
        manager = get_foo_buildmanager()

        with HDF5IO(self.target_path, manager=manager, mode='r') as read_io:
            read_root = read_io.read_builder()
            read_dataset_data = read_root.groups['test_group'].datasets['test_dataset'].data

            with HDF5IO(self.link_path, manager=manager, mode='w') as write_io:
                root2 = GroupBuilder(name='root')
                dataset = DatasetBuilder(name='link_to_test_dataset', data=read_dataset_data)
                root2.set_dataset(dataset)
                write_io.write_builder(root2, link_data=True)

        os.remove(self.target_path)
        with self.assertWarnsWith(BrokenLinkWarning, 'Path to Group altered/broken at /link_to_test_dataset'):
            with HDF5IO(self.link_path, manager=get_foo_buildmanager(), mode='r') as read_io:
                bldr = read_io.read_builder()
                self.assertDictEqual(bldr.links, {})


class TestBuildWriteLinkToLink(TestCase):

    def setUp(self):
        self.paths = [
            get_temp_filepath(),
            get_temp_filepath(),
            get_temp_filepath()
        ]
        self.ios = []

    def tearDown(self):
        for p in self.paths:
            if os.path.exists(p):
                os.remove(p)

    def test_external_link_to_external_link(self):
        """Test writing a file with external links to external links."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        manager = get_foo_buildmanager()
        with HDF5IO(self.paths[0], manager=manager, mode='r') as read_io:
            read_foofile = read_io.read()
            # make external link to existing group
            foofile2 = FooFile(foo_link=read_foofile.buckets['bucket1'].foos['foo1'])

            with HDF5IO(self.paths[1], manager=manager, mode='w') as write_io:
                write_io.write(foofile2)

        manager = get_foo_buildmanager()
        with HDF5IO(self.paths[1], manager=manager, mode='r') as read_io:
            self.ios.append(read_io)  # track IO objects for tearDown
            read_foofile2 = read_io.read()
            foofile3 = FooFile(foo_link=read_foofile2.foo_link)  # make external link to external link

            with HDF5IO(self.paths[2], manager=manager, mode='w') as write_io:
                write_io.write(foofile3)

        with HDF5IO(self.paths[2], manager=get_foo_buildmanager(), mode='r') as read_io:
            self.ios.append(read_io)  # track IO objects for tearDown
            read_foofile3 = read_io.read()

            self.assertEqual(read_foofile3.foo_link.container_source, self.paths[0])

    def test_external_link_to_soft_link(self):
        """Test writing a file with external links to external links."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket], foo_link=foo1)  # create soft link

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        manager = get_foo_buildmanager()
        with HDF5IO(self.paths[0], manager=manager, mode='r') as read_io:
            read_foofile = read_io.read()
            foofile2 = FooFile(foo_link=read_foofile.foo_link)  # make external link to existing soft link

            with HDF5IO(self.paths[1], manager=manager, mode='w') as write_io:
                write_io.write(foofile2)

        manager = get_foo_buildmanager()
        with HDF5IO(self.paths[1], manager=manager, mode='r') as read_io:
            self.ios.append(read_io)  # track IO objects for tearDown
            read_foofile2 = read_io.read()
            foofile3 = FooFile(foo_link=read_foofile2.foo_link)  # make external link to external link

            with HDF5IO(self.paths[2], manager=manager, mode='w') as write_io:
                write_io.write(foofile3)

        with HDF5IO(self.paths[2], manager=get_foo_buildmanager(), mode='r') as read_io:
            self.ios.append(read_io)  # track IO objects for tearDown
            read_foofile3 = read_io.read()

            self.assertEqual(read_foofile3.foo_link.container_source, self.paths[0])


class TestLinkData(TestCase):

    def setUp(self):
        self.target_path = get_temp_filepath()
        self.link_path = get_temp_filepath()
        root1 = GroupBuilder(name='root')
        subgroup = GroupBuilder(name='test_group')
        root1.set_group(subgroup)
        dataset = DatasetBuilder('test_dataset', data=[1, 2, 3, 4])
        subgroup.set_dataset(dataset)

        with HDF5IO(self.target_path, manager=get_foo_buildmanager(), mode='w') as io:
            io.write_builder(root1)

    def tearDown(self):
        if os.path.exists(self.target_path):
            os.remove(self.target_path)
        if os.path.exists(self.link_path):
            os.remove(self.link_path)

    def test_link_data_true(self):
        """Test that the argument link_data=True for write_builder creates an external link."""
        manager = get_foo_buildmanager()
        with HDF5IO(self.target_path, manager=manager, mode='r') as read_io:
            read_root = read_io.read_builder()
            read_dataset_data = read_root.groups['test_group'].datasets['test_dataset'].data

            with HDF5IO(self.link_path, manager=manager, mode='w') as write_io:
                root2 = GroupBuilder(name='root')
                dataset = DatasetBuilder(name='link_to_test_dataset', data=read_dataset_data)
                root2.set_dataset(dataset)
                write_io.write_builder(root2, link_data=True)

        with File(self.link_path, mode='r') as f:
            self.assertIsInstance(f.get('link_to_test_dataset', getlink=True), ExternalLink)

    def test_link_data_false(self):
        """Test that the argument link_data=False for write_builder copies the data."""
        manager = get_foo_buildmanager()
        with HDF5IO(self.target_path, manager=manager, mode='r') as read_io:
            read_root = read_io.read_builder()
            read_dataset_data = read_root.groups['test_group'].datasets['test_dataset'].data

            with HDF5IO(self.link_path, manager=manager, mode='w') as write_io:
                root2 = GroupBuilder(name='root')
                dataset = DatasetBuilder(name='link_to_test_dataset', data=read_dataset_data)
                root2.set_dataset(dataset)
                write_io.write_builder(root2, link_data=False)

        with File(self.link_path, mode='r') as f:
            self.assertFalse(isinstance(f.get('link_to_test_dataset', getlink=True), ExternalLink))
            self.assertListEqual(f.get('link_to_test_dataset')[:].tolist(), [1, 2, 3, 4])


class TestLoadNamespaces(TestCase):

    def setUp(self):
        self.manager = get_foo_buildmanager()
        self.path = get_temp_filepath()
        container = FooFile()
        with HDF5IO(self.path, manager=self.manager, mode='w') as io:
            io.write(container)

    def tearDown(self):
        if os.path.exists(self.path):
            os.remove(self.path)

    def create_test_namespace(self, name, version, source):
        file_spec = GroupSpec(doc="A FooFile", data_type_def='FooFile')
        spec_catalog = SpecCatalog()
        namespace = SpecNamespace(
            doc='a test namespace',
            name=name,
            schema=[{'source': source}],
            version=version,
            catalog=spec_catalog
        )
        spec_catalog.register_spec(file_spec, source)
        return namespace

    def write_test_file(self, path, ns_name, ns_source, version, mode):
        namespace = self.create_test_namespace(ns_name, version, ns_source)
        namespace_catalog = NamespaceCatalog()
        namespace_catalog.add_namespace(ns_name, namespace)
        type_map = TypeMap(namespace_catalog)
        type_map.register_container_type(ns_name, 'FooFile', FooFile)
        manager = BuildManager(type_map)
        container = FooFile()
        with HDF5IO(path, manager=manager, mode=mode) as io:
            io.write(container)

        return namespace_catalog

    def replace_cached_ns_version(self, path, namespace, cached_version, new_version):
        with h5py.File(path, mode='r+') as f:
            old_dict = f[f'/specifications/{namespace}/{cached_version}/namespace'][()].decode('utf-8')
            new_dict = old_dict.replace(f'"version":"{cached_version}"', f'"version":"{new_version}"')

            f[f'/specifications/{namespace}/{cached_version}/namespace'][()] = new_dict
            f.move(f'/specifications/{namespace}/{cached_version}', f'/specifications/{namespace}/{new_version}')

    def test_load_namespaces_none_version(self):
        """Test that reading a file with a cached namespace and None version works but raises a warning."""
        # make the file have group name "None" instead of "0.1.0" (namespace version is used as group name)
        # and set the version key to "None"
        with h5py.File(self.path, mode='r+') as f:
            # rename the group
            f.move('/specifications/test_core/0.1.0', '/specifications/test_core/None')

            # replace the namespace dataset with a serialized dict with the version key set to 'None'
            new_ns = ('{"namespaces":[{"doc":"a test namespace","schema":[{"source":"test"}],"name":"test_core",'
                      '"version":"None"}]}')
            f['/specifications/test_core/None/namespace'][()] = new_ns

        # load the namespace from file
        ns_catalog = NamespaceCatalog()
        msg = "Loaded namespace '%s' is unversioned. Please notify the extension author." % CORE_NAMESPACE
        with self.assertWarnsWith(UserWarning, msg):
            HDF5IO.load_namespaces(ns_catalog, self.path)

    def test_load_namespaces_unversioned(self):
        """Test that reading a file with a cached, unversioned version works but raises a warning."""
        # make the file have group name "unversioned" instead of "0.1.0" (namespace version is used as group name)
        # and remove the version key
        with h5py.File(self.path, mode='r+') as f:
            # rename the group
            f.move('/specifications/test_core/0.1.0', '/specifications/test_core/unversioned')

            # replace the namespace dataset with a serialized dict without the version key
            new_ns = ('{"namespaces":[{"doc":"a test namespace","schema":[{"source":"test"}],"name":"test_core"}]}')
            f['/specifications/test_core/unversioned/namespace'][()] = new_ns

        # load the namespace from file
        ns_catalog = NamespaceCatalog()
        msg = ("Loaded namespace '%s' is missing the required key 'version'. Version will be set to "
               "'%s'. Please notify the extension author." % (CORE_NAMESPACE, SpecNamespace.UNVERSIONED))
        with self.assertWarnsWith(UserWarning, msg):
            HDF5IO.load_namespaces(ns_catalog, self.path)

    def test_load_namespaces_multiple_duplicate_versions(self):
        """Test that loading a file with a cached namespace will warn if newer version than already loaded namespace"""

        # write file with two different namespaces
        namespace_catalog = NamespaceCatalog()
        ns1 = self.create_test_namespace('test_ext1', '0.1.0', 'test1.yaml')
        ns2 = self.create_test_namespace('test_ext2', '0.1.0', 'test2.yaml')
        namespace_catalog.add_namespace('test_ext1', ns1)
        namespace_catalog.add_namespace('test_ext2', ns2)
        type_map = TypeMap(namespace_catalog)
        type_map.register_container_type('test_ext1', 'FooFile', FooFile)
        type_map.register_container_type('test_ext2', 'FooFile', FooFile)
        manager = BuildManager(type_map)
        container = FooFile()

        path = get_temp_filepath()
        with HDF5IO(path, manager=manager, mode='w') as io:
            io.write(container)

        # modify the versions of the example namespaces
        self.replace_cached_ns_version(path=path,
                                       namespace='test_ext1',
                                       cached_version='0.1.0',
                                       new_version='100.0.0')
        self.replace_cached_ns_version(path=path,
                                       namespace='test_ext2',
                                       cached_version='0.1.0',
                                       new_version='100.0.0')

        # test warning is raised when loading the file and a newer version is cached
        msg = ("Ignoring the following cached namespace(s) because another version is already loaded:\n"
               "test_ext1 - cached version: 100.0.0, loaded version: 0.1.0\n"
               "test_ext2 - cached version: 100.0.0, loaded version: 0.1.0\n"
               "The loaded extension(s) may not be compatible with the cached extension(s) in the file. "
               "Please check the extension documentation and ignore this warning if these versions are "
               "compatible.")
        with self.assertWarnsWith(UserWarning, msg):
            HDF5IO.load_namespaces(namespace_catalog, path)

    def test_load_namespaces_path(self):
        """Test that loading namespaces given a path is OK and returns the correct dictionary."""
        ns_catalog = NamespaceCatalog()
        d = HDF5IO.load_namespaces(ns_catalog, self.path)
        # test_core has no dependencies
        self.assertEqual(d, {'test_core': {}})
        # source types should be stored on the catalog
        self.assertTupleEqual(ns_catalog.get_source_types('test_core'), ('Foo', 'FooBucket', 'FooFile'))

    def test_load_namespaces_no_path_no_file(self):
        """Test that loading namespaces without a path or file raises an error."""
        ns_catalog = NamespaceCatalog()

        msg = "Either the 'path' or 'file' argument must be supplied."
        with self.assertRaisesWith(ValueError, msg):
            HDF5IO.load_namespaces(ns_catalog)

    def test_load_namespaces_file_no_path(self):
        """
        Test that loading namespaces from an h5py.File not backed by a file on disk is OK and does not close the file.
        """
        with open(self.path, 'rb') as raw_file:
            buffer = BytesIO(raw_file.read())
            file_obj = h5py.File(buffer, 'r')

        ns_catalog = NamespaceCatalog()
        d = HDF5IO.load_namespaces(ns_catalog, file=file_obj)

        self.assertTrue(file_obj.__bool__())  # check file object is still open
        self.assertEqual(d, {'test_core': {}})

        file_obj.close()

    def test_load_namespaces_file_path_matched(self):
        """Test that loading namespaces given an h5py.File and path is OK and does not close the file."""
        with h5py.File(self.path, 'r') as file_obj:
            ns_catalog = NamespaceCatalog()
            d = HDF5IO.load_namespaces(ns_catalog, path=self.path, file=file_obj)
            self.assertTrue(file_obj.__bool__())  # check file object is still open
            self.assertEqual(d, {'test_core': {}})

    def test_load_namespaces_file_path_mismatched(self):
        """Test that loading namespaces given an h5py.File and path that are mismatched raises an error."""
        with h5py.File(self.path, 'r') as file_obj:
            ns_catalog = NamespaceCatalog()

            msg = "You argued 'different_path' as this object's path, but supplied a file with filename: %s" % self.path
            with self.assertRaisesWith(ValueError, msg):
                HDF5IO.load_namespaces(ns_catalog, path='different_path', file=file_obj)

    def test_load_namespaces_with_pathlib_path(self):
        """Test that loading a namespace using a valid pathlib Path is OK and returns the correct dictionary."""
        pathlib_path = Path(self.path)
        ns_catalog = NamespaceCatalog()
        d = HDF5IO.load_namespaces(ns_catalog, pathlib_path)
        self.assertEqual(d, {'test_core': {}})

    def test_load_namespaces_with_dependencies(self):
        """Test loading namespaces where one includes another."""
        class MyFoo(Container):
            pass

        myfoo_spec = GroupSpec(doc="A MyFoo", data_type_def='MyFoo', data_type_inc='Foo')
        spec_catalog = SpecCatalog()
        name = 'test_core2'
        namespace = SpecNamespace(
            doc='a test namespace',
            name=name,
            schema=[{'source': 'test2.yaml', 'namespace': 'test_core'}],  # depends on test_core
            version='0.1.0',
            catalog=spec_catalog
        )
        spec_catalog.register_spec(myfoo_spec, 'test2.yaml')
        namespace_catalog = NamespaceCatalog()
        namespace_catalog.add_namespace(name, namespace)
        type_map = TypeMap(namespace_catalog)
        type_map.register_container_type(name, 'MyFoo', MyFoo)
        type_map.merge(self.manager.type_map, ns_catalog=True)
        manager = BuildManager(type_map)
        container = MyFoo(name='myfoo')
        with HDF5IO(self.path, manager=manager, mode='a') as io:  # append to file
            io.write(container)

        ns_catalog = NamespaceCatalog()
        d = HDF5IO.load_namespaces(ns_catalog, self.path)
        self.assertEqual(d, {
            'test_core': {},
            'test_core2': {'test_core': ('Foo', 'FooBucket', 'FooFile')},
        })
        self.assertTupleEqual(ns_catalog.get_source_types('test_core'), ('Foo', 'FooBucket', 'FooFile'))

    def test_load_namespaces_no_specloc(self):
        """Test loading namespaces where the file does not contain a SPEC_LOC_ATTR."""
        # delete the spec location attribute from the file
        with h5py.File(self.path, mode='r+') as f:
            del f.attrs[SPEC_LOC_ATTR]

        # load the namespace from file
        ns_catalog = NamespaceCatalog()
        ret = HDF5IO.load_namespaces(ns_catalog, self.path)
        self.assertDictEqual(ret, {})

    def test_load_namespaces_resolve_custom_deps(self):
        """Test that reading a file with a cached namespace and different def/inc keys works."""
        # Setup all the data we need
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.path, manager=self.manager, mode='w') as io:
            io.write(foofile)

        with h5py.File(self.path, mode='r+') as f:
            # add two types where one extends the other and overrides an attribute
            # check that the inherited attribute resolves correctly despite having a different def/inc key than those
            # used in the namespace catalog
            added_types = (',{"data_type_def":"BigFoo","data_type_inc":"Foo","doc":"doc","attributes":['
                           '{"name":"my_attr","dtype":"text","doc":"an attr"}]},'
                           '{"data_type_def":"BiggerFoo","data_type_inc":"BigFoo","doc":"doc"}]}')
            old_test_source = f['/specifications/test_core/0.1.0/test']
            # strip the ]} from end, then add to groups
            if H5PY_3:  # string datasets are returned as bytes
                old_test_source[()] = old_test_source[()][0:-2].decode('utf-8') + added_types
            else:
                old_test_source[()] = old_test_source[()][0:-2] + added_types
            new_ns = ('{"namespaces":[{"doc":"a test namespace","schema":['
                      '{"namespace":"test_core","my_data_types":["Foo"]},'
                      '{"source":"test-ext.extensions"}'
                      '],"name":"test-ext","version":"0.1.0"}]}')
            f.create_dataset('/specifications/test-ext/0.1.0/namespace', data=new_ns)
            new_ext = '{"groups":[{"my_data_type_def":"FooExt","my_data_type_inc":"Foo","doc":"doc"}]}'
            f.create_dataset('/specifications/test-ext/0.1.0/test-ext.extensions', data=new_ext)

        # load the namespace from file
        ns_catalog = NamespaceCatalog(CustomGroupSpec, CustomDatasetSpec, CustomSpecNamespace)
        namespace_types = HDF5IO.load_namespaces(ns_catalog, self.path)

        # test that the source types are correct
        expected = ('Foo', 'FooBucket', 'FooFile', 'BigFoo', 'BiggerFoo')
        self.assertTupleEqual(ns_catalog.get_source_types('test_core'), expected)
        self.assertTupleEqual(ns_catalog.get_source_types('test-ext'), ('FooExt',))

        # test that the dependencies are correct
        expected = ('Foo',)
        self.assertTupleEqual(namespace_types['test-ext']['test_core'], expected)
        # test that the types are loaded
        types = ns_catalog.get_types('test-ext.extensions')
        expected = ('FooExt',)
        self.assertTupleEqual(types, expected)

        # test that the def_key is updated for test-ext ns
        foo_ext_spec = ns_catalog.get_spec('test-ext', 'FooExt')
        self.assertTrue('my_data_type_def' in foo_ext_spec)
        self.assertTrue('my_data_type_inc' in foo_ext_spec)

        # test that the data_type_def is replaced with my_data_type_def for test_core ns
        bigger_foo_spec = ns_catalog.get_spec('test_core', 'BiggerFoo')
        self.assertTrue('my_data_type_def' in bigger_foo_spec)
        self.assertTrue('my_data_type_inc' in bigger_foo_spec)

        # test that my_attr is properly inherited in BiggerFoo from BigFoo and attr1, attr3 are inherited from Foo
        self.assertTrue(len(bigger_foo_spec.attributes) == 3)


class TestGetNamespaces(TestCase):

    def create_test_namespace(self, name, version):
        file_spec = GroupSpec(doc="A FooFile", data_type_def='FooFile')
        spec_catalog = SpecCatalog()
        namespace = SpecNamespace(
            doc='a test namespace',
            name=name,
            schema=[{'source': 'test.yaml'}],
            version=version,
            catalog=spec_catalog
        )
        spec_catalog.register_spec(file_spec, 'test.yaml')
        return namespace

    def write_test_file(self, name, version, mode):
        namespace = self.create_test_namespace(name, version)
        namespace_catalog = NamespaceCatalog()
        namespace_catalog.add_namespace(name, namespace)
        type_map = TypeMap(namespace_catalog)
        type_map.register_container_type(name, 'FooFile', FooFile)
        manager = BuildManager(type_map)
        with HDF5IO(self.path, manager=manager, mode=mode) as io:
            io.write(self.container)

    def setUp(self):
        self.path = get_temp_filepath()
        self.container = FooFile()

    def tearDown(self):
        if os.path.exists(self.path):
            os.remove(self.path)

    # see other tests for path & file match/mismatch testing in TestLoadNamespaces

    def test_get_namespaces_with_path(self):
        """Test getting namespaces given a path."""
        self.write_test_file('test_core', '0.1.0', 'w')

        ret = HDF5IO.get_namespaces(path=self.path)
        self.assertEqual(ret, {'test_core': '0.1.0'})

    def test_get_namespaces_with_file(self):
        """Test getting namespaces given a file object."""
        self.write_test_file('test_core', '0.1.0', 'w')

        with File(self.path, 'r') as f:
            ret = HDF5IO.get_namespaces(file=f)
            self.assertEqual(ret, {'test_core': '0.1.0'})
            self.assertTrue(f.__bool__())  # check file object is still open

    def test_get_namespaces_different_versions(self):
        """Test getting namespaces with multiple versions given a path."""
        # write file with spec with smaller version string
        self.write_test_file('test_core', '0.0.10', 'w')

        # append to file with spec with larger version string
        self.write_test_file('test_core', '0.1.0', 'a')

        ret = HDF5IO.get_namespaces(path=self.path)
        self.assertEqual(ret, {'test_core': '0.1.0'})

    def test_get_namespaces_multiple_namespaces(self):
        """Test getting multiple namespaces given a path."""
        self.write_test_file('test_core1', '0.0.10', 'w')
        self.write_test_file('test_core2', '0.1.0', 'a')

        ret = HDF5IO.get_namespaces(path=self.path)
        self.assertEqual(ret, {'test_core1': '0.0.10', 'test_core2': '0.1.0'})

    def test_get_namespaces_none_version(self):
        """Test getting namespaces where file has one None-versioned namespace."""
        self.write_test_file('test_core', '0.1.0', 'w')

        # make the file have group name "None" instead of "0.1.0" (namespace version is used as group name)
        # and set the version key to "None"
        with h5py.File(self.path, mode='r+') as f:
            # rename the group
            f.move('/specifications/test_core/0.1.0', '/specifications/test_core/None')

            # replace the namespace dataset with a serialized dict with the version key set to 'None'
            new_ns = ('{"namespaces":[{"doc":"a test namespace","schema":[{"source":"test"}],"name":"test_core",'
                      '"version":"None"}]}')
            f['/specifications/test_core/None/namespace'][()] = new_ns

        ret = HDF5IO.get_namespaces(path=self.path)
        self.assertEqual(ret, {'test_core': 'None'})

    def test_get_namespaces_none_and_other_version(self):
        """Test getting namespaces file has a namespace with a normal version and an 'None" version."""
        self.write_test_file('test_core', '0.1.0', 'w')

        # make the file have group name "None" instead of "0.1.0" (namespace version is used as group name)
        # and set the version key to "None"
        with h5py.File(self.path, mode='r+') as f:
            # rename the group
            f.move('/specifications/test_core/0.1.0', '/specifications/test_core/None')

            # replace the namespace dataset with a serialized dict with the version key set to 'None'
            new_ns = ('{"namespaces":[{"doc":"a test namespace","schema":[{"source":"test"}],"name":"test_core",'
                      '"version":"None"}]}')
            f['/specifications/test_core/None/namespace'][()] = new_ns

        # append to file with spec with a larger version string
        self.write_test_file('test_core', '0.2.0', 'a')

        ret = HDF5IO.get_namespaces(path=self.path)
        self.assertEqual(ret, {'test_core': '0.2.0'})

    def test_get_namespaces_unversioned(self):
        """Test getting namespaces where file has one unversioned namespace."""
        self.write_test_file('test_core', '0.1.0', 'w')

        # make the file have group name "unversioned" instead of "0.1.0" (namespace version is used as group name)
        with h5py.File(self.path, mode='r+') as f:
            # rename the group
            f.move('/specifications/test_core/0.1.0', '/specifications/test_core/unversioned')

            # replace the namespace dataset with a serialized dict without the version key
            new_ns = ('{"namespaces":[{"doc":"a test namespace","schema":[{"source":"test"}],"name":"test_core"}]}')
            f['/specifications/test_core/unversioned/namespace'][()] = new_ns

        ret = HDF5IO.get_namespaces(path=self.path)
        self.assertEqual(ret, {'test_core': 'unversioned'})

    def test_get_namespaces_unversioned_and_other(self):
        """Test getting namespaces file has a namespace with a normal version and an 'unversioned" version."""
        self.write_test_file('test_core', '0.1.0', 'w')

        # make the file have group name "unversioned" instead of "0.1.0" (namespace version is used as group name)
        with h5py.File(self.path, mode='r+') as f:
            # rename the group
            f.move('/specifications/test_core/0.1.0', '/specifications/test_core/unversioned')

            # replace the namespace dataset with a serialized dict without the version key
            new_ns = ('{"namespaces":[{"doc":"a test namespace","schema":[{"source":"test"}],"name":"test_core"}]}')
            f['/specifications/test_core/unversioned/namespace'][()] = new_ns

        # append to file with spec with a larger version string
        self.write_test_file('test_core', '0.2.0', 'a')

        ret = HDF5IO.get_namespaces(path=self.path)
        self.assertEqual(ret, {'test_core': '0.2.0'})

    def test_get_namespaces_no_specloc(self):
        """Test getting namespaces where the file does not contain a SPEC_LOC_ATTR."""
        self.write_test_file('test_core', '0.1.0', 'w')

        # delete the spec location attribute from the file
        with h5py.File(self.path, mode='r+') as f:
            del f.attrs[SPEC_LOC_ATTR]

        # load the namespace from file
        ret = HDF5IO.get_namespaces(path=self.path)
        self.assertDictEqual(ret, {})


class TestExport(TestCase):
    """Test exporting HDF5 to HDF5 using HDF5IO.export_container_to_hdf5."""

    def setUp(self):
        self.paths = [
            get_temp_filepath(),
            get_temp_filepath(),
            get_temp_filepath(),
            get_temp_filepath(),
        ]
        self.ios = []

    def tearDown(self):
        for p in self.paths:
            if os.path.exists(p):
                os.remove(p)

    def test_basic(self):
        """Test that exporting a written container works."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io:
            with HDF5IO(self.paths[1], mode='w') as export_io:
                export_io.export(src_io=read_io)

        self.assertTrue(os.path.exists(self.paths[1]))
        self.assertEqual(foofile.container_source, self.paths[0])

        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='r') as read_io:
            read_foofile = read_io.read()
            self.assertEqual(read_foofile.container_source, self.paths[1])
            self.assertContainerEqual(foofile, read_foofile, ignore_hdmf_attrs=True)
            self.assertEqual(os.path.abspath(read_foofile.buckets['bucket1'].foos['foo1'].my_data.file.filename),
                             self.paths[1])

    def test_basic_container(self):
        """Test that exporting a written container, passing in the container arg, works."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io:
            read_foofile = read_io.read()

            with HDF5IO(self.paths[1], mode='w') as export_io:
                export_io.export(src_io=read_io, container=read_foofile)

        self.assertTrue(os.path.exists(self.paths[1]))
        self.assertEqual(foofile.container_source, self.paths[0])

        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='r') as read_io:
            read_foofile = read_io.read()
            self.assertEqual(read_foofile.container_source, self.paths[1])
            self.assertContainerEqual(foofile, read_foofile, ignore_hdmf_attrs=True)

    def test_container_part(self):
        """Test that exporting a part of a written container raises an error."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io:
            read_foofile = read_io.read()

            with HDF5IO(self.paths[1], mode='w') as export_io:
                msg = ("The provided container must be the root of the hierarchy of the source used to read the "
                       "container.")
                with self.assertRaisesWith(ValueError, msg):
                    export_io.export(src_io=read_io, container=read_foofile.buckets['bucket1'])

    def test_container_unknown(self):
        """Test that exporting a container that did not come from the src_io object raises an error."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io:

            with HDF5IO(self.paths[1], mode='w') as export_io:
                dummy_file = FooFile(buckets=[])
                msg = "The provided container must have been read by the provided src_io."
                with self.assertRaisesWith(ValueError, msg):
                    export_io.export(src_io=read_io, container=dummy_file)

    def test_cache_spec_true(self):
        """Test that exporting with cache_spec works."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io:
            read_foofile = read_io.read()

            with HDF5IO(self.paths[1], mode='w') as export_io:
                export_io.export(
                    src_io=read_io,
                    container=read_foofile,
                )

        with File(self.paths[1], 'r') as f:
            self.assertIn("test_core", f["specifications"])

    def test_cache_spec_false(self):
        """Test that exporting with cache_spec works."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io:
            read_foofile = read_io.read()

            with HDF5IO(self.paths[1], mode='w') as export_io:
                export_io.export(
                    src_io=read_io,
                    container=read_foofile,
                    cache_spec=False,
                )

        with File(self.paths[1], 'r') as f:
            self.assertNotIn('specifications', f)

    def test_soft_link_group(self):
        """Test that exporting a written file with soft linked groups keeps links within the file."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket], foo_link=foo1)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io:

            with HDF5IO(self.paths[1], mode='w') as export_io:
                export_io.export(src_io=read_io)

        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='r') as read_io:
            self.ios.append(read_io)  # track IO objects for tearDown
            read_foofile2 = read_io.read()

            # make sure the linked group is within the same file
            self.assertEqual(read_foofile2.foo_link.container_source, self.paths[1])

    def test_soft_link_dataset(self):
        """Test that exporting a written file with soft linked datasets keeps links within the file."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket], foofile_data=foo1.my_data)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io:
            self.ios.append(read_io)  # track IO objects for tearDown

            with HDF5IO(self.paths[1], mode='w') as export_io:
                export_io.export(src_io=read_io)

        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='r') as read_io:
            self.ios.append(read_io)  # track IO objects for tearDown
            read_foofile2 = read_io.read()

            # make sure the linked dataset is within the same file
            self.assertEqual(read_foofile2.foofile_data.file.filename, self.paths[1])

    def test_soft_link_group_modified(self):
        """Test that exporting a written file with soft linked groups keeps links within the file."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket], foo_link=foo1)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io:
            read_foofile2 = read_io.read()
            read_foofile2.foo_link.set_modified()  # trigger a rebuild of foo_link and its parents

            with HDF5IO(self.paths[1], mode='w') as export_io:
                export_io.export(src_io=read_io, container=read_foofile2)

        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='r') as read_io:
            self.ios.append(read_io)  # track IO objects for tearDown
            read_foofile2 = read_io.read()

            # make sure the linked group is within the same file
            self.assertEqual(read_foofile2.foo_link.container_source, self.paths[1])

        # make sure the linked group is a soft link
        with File(self.paths[1], 'r') as f:
            self.assertEqual(f['links/foo_link'].file.filename, self.paths[1])
            self.assertIsInstance(f.get('links/foo_link', getlink=True), h5py.SoftLink)

    def test_soft_link_group_modified_rel_path(self):
        """Test that exporting a written file with soft linked groups keeps links within the file."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket], foo_link=foo1)
        # make temp files in relative path location
        self.paths[0] = os.path.basename(self.paths[0])
        self.paths[1] = os.path.basename(self.paths[1])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io:
            read_foofile2 = read_io.read()
            read_foofile2.foo_link.set_modified()  # trigger a rebuild of foo_link and its parents

            with HDF5IO(self.paths[1], mode='w') as export_io:
                export_io.export(src_io=read_io, container=read_foofile2)

        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='r') as read_io:
            self.ios.append(read_io)  # track IO objects for tearDown
            read_foofile2 = read_io.read()

            # make sure the linked group is within the same file
            self.assertEqual(read_foofile2.foo_link.container_source, os.path.abspath(self.paths[1]))

        # make sure the linked group is a soft link
        with File(self.paths[1], 'r') as f:
            self.assertEqual(f['links/foo_link'].file.filename, self.paths[1])
            self.assertIsInstance(f.get('links/foo_link', getlink=True), h5py.SoftLink)

    def test_external_link_group(self):
        """Test that exporting a written file with external linked groups maintains the links."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as read_io:
            read_io.write(foofile)

        manager = get_foo_buildmanager()
        with HDF5IO(self.paths[0], manager=manager, mode='r') as read_io:
            read_foofile = read_io.read()
            # make external link to existing group
            foofile2 = FooFile(foo_link=read_foofile.buckets['bucket1'].foos['foo1'])

            with HDF5IO(self.paths[1], manager=manager, mode='w') as write_io:
                write_io.write(foofile2)

        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='r') as read_io:
            self.ios.append(read_io)  # track IO objects for tearDown

            with HDF5IO(self.paths[2], mode='w') as export_io:
                export_io.export(src_io=read_io)

        with HDF5IO(self.paths[2], manager=get_foo_buildmanager(), mode='r') as read_io:
            self.ios.append(read_io)  # track IO objects for tearDown
            read_foofile2 = read_io.read()

            # make sure the linked group is read from the first file
            self.assertEqual(read_foofile2.foo_link.container_source, self.paths[0])

    def test_external_link_group_rel_path(self):
        """Test that exporting a written file from a relative filepath works."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])
        # make temp files in relative path location
        self.paths[0] = os.path.basename(self.paths[0])
        self.paths[1] = os.path.basename(self.paths[1])
        self.paths[2] = os.path.basename(self.paths[2])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as read_io:
            read_io.write(foofile)

        manager = get_foo_buildmanager()
        with HDF5IO(self.paths[0], manager=manager, mode='r') as read_io:
            read_foofile = read_io.read()
            # make external link to existing group
            foofile2 = FooFile(foo_link=read_foofile.buckets['bucket1'].foos['foo1'])

            with HDF5IO(self.paths[1], manager=manager, mode='w') as write_io:
                write_io.write(foofile2)

        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='r') as read_io:
            self.ios.append(read_io)  # track IO objects for tearDown

            with HDF5IO(self.paths[2], mode='w') as export_io:
                export_io.export(src_io=read_io)

        with HDF5IO(self.paths[2], manager=get_foo_buildmanager(), mode='r') as read_io:
            self.ios.append(read_io)  # track IO objects for tearDown
            read_foofile2 = read_io.read()

            # make sure the linked group is read from the first file
            self.assertEqual(read_foofile2.foo_link.container_source, os.path.abspath(self.paths[0]))

    def test_external_link_dataset(self):
        """Test that exporting a written file with external linked datasets maintains the links."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket], foofile_data=[1, 2, 3])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        manager = get_foo_buildmanager()
        with HDF5IO(self.paths[0], manager=manager, mode='r') as read_io:
            read_foofile = read_io.read()
            foofile2 = FooFile(foofile_data=read_foofile.foofile_data)  # make external link to existing dataset

            with HDF5IO(self.paths[1], manager=manager, mode='w') as write_io:
                write_io.write(foofile2)

        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='r') as read_io:
            self.ios.append(read_io)  # track IO objects for tearDown

            with HDF5IO(self.paths[2], mode='w') as export_io:
                export_io.export(src_io=read_io)

        with HDF5IO(self.paths[2], manager=get_foo_buildmanager(), mode='r') as read_io:
            self.ios.append(read_io)  # track IO objects for tearDown
            read_foofile2 = read_io.read()

            # make sure the linked dataset is read from the first file
            self.assertEqual(read_foofile2.foofile_data.file.filename, self.paths[0])

    def test_external_link_link(self):
        """Test that exporting a written file with external links to external links maintains the links."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        manager = get_foo_buildmanager()
        with HDF5IO(self.paths[0], manager=manager, mode='r') as read_io:
            read_foofile = read_io.read()
            # make external link to existing group
            foofile2 = FooFile(foo_link=read_foofile.buckets['bucket1'].foos['foo1'])

            with HDF5IO(self.paths[1], manager=manager, mode='w') as write_io:
                write_io.write(foofile2)

        manager = get_foo_buildmanager()
        with HDF5IO(self.paths[1], manager=manager, mode='r') as read_io:
            self.ios.append(read_io)  # track IO objects for tearDown
            read_foofile2 = read_io.read()
            foofile3 = FooFile(foo_link=read_foofile2.foo_link)  # make external link to external link

            with HDF5IO(self.paths[2], manager=manager, mode='w') as write_io:
                write_io.write(foofile3)

        with HDF5IO(self.paths[2], manager=get_foo_buildmanager(), mode='r') as read_io:
            self.ios.append(read_io)  # track IO objects for tearDown

            with HDF5IO(self.paths[3], mode='w') as export_io:
                export_io.export(src_io=read_io)

        with HDF5IO(self.paths[3], manager=get_foo_buildmanager(), mode='r') as read_io:
            self.ios.append(read_io)  # track IO objects for tearDown
            read_foofile3 = read_io.read()

            # make sure the linked group is read from the first file
            self.assertEqual(read_foofile3.foo_link.container_source, self.paths[0])

    def test_new_soft_link(self):
        """Test that exporting a file with a newly created soft link makes the link internally."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        manager = get_foo_buildmanager()
        with HDF5IO(self.paths[0], manager=manager, mode='r') as read_io:
            read_foofile = read_io.read()
            # make external link to existing group
            read_foofile.foo_link = read_foofile.buckets['bucket1'].foos['foo1']

            with HDF5IO(self.paths[1], mode='w') as export_io:
                export_io.export(src_io=read_io, container=read_foofile)

        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='r') as read_io:
            self.ios.append(read_io)  # track IO objects for tearDown
            read_foofile2 = read_io.read()

            # make sure the linked group is read from the exported file
            self.assertEqual(read_foofile2.foo_link.container_source, self.paths[1])

    def test_attr_reference(self):
        """Test that exporting a written file with attribute references maintains the references."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket], foo_ref_attr=foo1)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as read_io:
            read_io.write(foofile)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io:

            with HDF5IO(self.paths[1], mode='w') as export_io:
                export_io.export(src_io=read_io)

        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='r') as read_io:
            read_foofile2 = read_io.read()

            # make sure the attribute reference resolves to the container within the same file
            self.assertIs(read_foofile2.foo_ref_attr, read_foofile2.buckets['bucket1'].foos['foo1'])

        with File(self.paths[1], 'r') as f:
            self.assertIsInstance(f.attrs['foo_ref_attr'], h5py.Reference)

    def test_pop_data(self):
        """Test that exporting a written container after removing an element from it works."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io:
            read_foofile = read_io.read()
            read_foofile.remove_bucket('bucket1')  # remove child group

            with HDF5IO(self.paths[1], mode='w') as export_io:
                export_io.export(src_io=read_io, container=read_foofile)

        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='r') as read_io:
            read_foofile2 = read_io.read()

            # make sure the read foofile has no buckets
            self.assertDictEqual(read_foofile2.buckets, {})

        # check that file size of file 2 is smaller
        self.assertTrue(os.path.getsize(self.paths[0]) > os.path.getsize(self.paths[1]))

    def test_pop_linked_group(self):
        """Test that exporting a written container after removing a linked element from it works."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket], foo_link=foo1)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io:
            read_foofile = read_io.read()
            read_foofile.buckets['bucket1'].remove_foo('foo1')  # remove child group

            with HDF5IO(self.paths[1], mode='w') as export_io:
                msg = ("links (links): Linked Foo 'foo1' has no parent. Remove the link or ensure the linked "
                       "container is added properly.")
                with self.assertRaisesWith(OrphanContainerBuildError, msg):
                    export_io.export(src_io=read_io, container=read_foofile)

    def test_append_data(self):
        """Test that exporting a written container after adding groups, links, and references to it works."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io:
            read_foofile = read_io.read()

            # create a foo with link to existing dataset my_data, add the foo to new foobucket
            # this should make a soft link within the exported file
            foo2 = Foo('foo2', read_foofile.buckets['bucket1'].foos['foo1'].my_data, "I am foo2", 17, 3.14)
            foobucket2 = FooBucket('bucket2', [foo2])
            read_foofile.add_bucket(foobucket2)

            # also add link from foofile to new foo2 container
            read_foofile.foo_link = foo2

            # also add link from foofile to new foo2.my_data dataset which is a link to foo1.my_data dataset
            read_foofile.foofile_data = foo2.my_data

            # also add reference from foofile to new foo2
            read_foofile.foo_ref_attr = foo2

            with HDF5IO(self.paths[1], mode='w') as export_io:
                export_io.export(src_io=read_io, container=read_foofile)

        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='r') as read_io:
            self.ios.append(read_io)  # track IO objects for tearDown
            read_foofile2 = read_io.read()

            # test new soft link to dataset in file
            self.assertIs(read_foofile2.buckets['bucket1'].foos['foo1'].my_data,
                          read_foofile2.buckets['bucket2'].foos['foo2'].my_data)

            # test new soft link to group in file
            self.assertIs(read_foofile2.foo_link, read_foofile2.buckets['bucket2'].foos['foo2'])

            # test new soft link to new soft link to dataset in file
            self.assertIs(read_foofile2.buckets['bucket1'].foos['foo1'].my_data, read_foofile2.foofile_data)

            # test new attribute reference to new group in file
            self.assertIs(read_foofile2.foo_ref_attr, read_foofile2.buckets['bucket2'].foos['foo2'])

        with File(self.paths[1], 'r') as f:
            self.assertEqual(f['foofile_data'].file.filename, self.paths[1])
            self.assertIsInstance(f.attrs['foo_ref_attr'], h5py.Reference)

    def test_append_dataset_of_references(self):
        """Test that exporting a written container with a dataset of references works."""
        bazs = []
        num_bazs = 1
        for i in range(num_bazs):
            bazs.append(Baz(name='baz%d' % i))
        array_bazs=np.array(bazs)
        wrapped_bazs = H5DataIO(array_bazs, maxshape=(None,))
        baz_data = BazData(name='baz_data1', data=wrapped_bazs)
        bucket = BazBucket(name='bucket1', bazs=bazs.copy(), baz_data=baz_data)

        with HDF5IO(self.paths[0], manager=get_baz_buildmanager(), mode='w') as write_io:
            write_io.write(bucket)

        with HDF5IO(self.paths[0], manager=get_baz_buildmanager(), mode='a') as append_io:
            read_bucket1 = append_io.read()
            new_baz = Baz(name='new')
            read_bucket1.add_baz(new_baz)
            append_io.write(read_bucket1)

        with HDF5IO(self.paths[0], manager=get_baz_buildmanager(), mode='a') as ref_io:
            read_bucket1 = ref_io.read()
            DoR = read_bucket1.baz_data.data
            DoR.append(read_bucket1.bazs['new'])

        with HDF5IO(self.paths[0], manager=get_baz_buildmanager(), mode='r') as read_io:
            read_bucket1 = read_io.read()
            self.assertEqual(len(read_bucket1.baz_data.data), 2)
            self.assertIs(read_bucket1.baz_data.data[1], read_bucket1.bazs["new"])

    def test_append_dataset_of_references_compound(self):
        """Test that exporting a written container with a dataset of references of compound data type works."""
        bazs = []
        baz_pairs = []
        num_bazs = 10
        for i in range(num_bazs):
            b = Baz(name='baz%d' % i)
            bazs.append(b)
            baz_pairs.append((i, b))
        baz_cpd_data = BazCpdData(name='baz_cpd_data1', data=H5DataIO(baz_pairs, maxshape=(None,)))
        bucket = BazBucket(name='bucket1', bazs=bazs.copy(), baz_cpd_data=baz_cpd_data)

        with HDF5IO(self.paths[0], manager=get_baz_buildmanager(), mode='w') as write_io:
            write_io.write(bucket)

        with HDF5IO(self.paths[0], manager=get_baz_buildmanager(), mode='a') as append_io:
            read_bucket1 = append_io.read()
            new_baz = Baz(name='new')
            read_bucket1.add_baz(new_baz)
            append_io.write(read_bucket1)

        with HDF5IO(self.paths[0], manager=get_baz_buildmanager(), mode='a') as ref_io:
            read_bucket1 = ref_io.read()
            cpd_DoR = read_bucket1.baz_cpd_data.data
            builder = ref_io.manager.get_builder(read_bucket1.bazs['new'])
            ref = ref_io._create_ref(builder)
            append_data(cpd_DoR.dataset, (11, ref))

        with HDF5IO(self.paths[0], manager=get_baz_buildmanager(), mode='r') as read_io:
            read_bucket2 = read_io.read()

            self.assertEqual(read_bucket2.baz_cpd_data.data[-1][0], 11)
            self.assertIs(read_bucket2.baz_cpd_data.data[-1][1], read_bucket2.bazs['new'])


    def test_append_dataset_of_references_orphaned_target(self):
        bazs = []
        num_bazs = 1
        for i in range(num_bazs):
            bazs.append(Baz(name='baz%d' % i))
        array_bazs=np.array(bazs)
        wrapped_bazs = H5DataIO(array_bazs, maxshape=(None,))
        baz_data = BazData(name='baz_data1', data=wrapped_bazs)
        bucket = BazBucket(name='bucket1', bazs=bazs.copy(), baz_data=baz_data)

        with HDF5IO(self.paths[0], manager=get_baz_buildmanager(), mode='w') as write_io:
            write_io.write(bucket)

        with HDF5IO(self.paths[0], manager=get_baz_buildmanager(), mode='a') as ref_io:
            read_bucket1 = ref_io.read()
            new_baz = Baz(name='new')
            read_bucket1.add_baz(new_baz)
            DoR = read_bucket1.baz_data.data
            with self.assertRaises(ValueError):
                DoR.append(read_bucket1.bazs['new'])

    def test_append_external_link_data(self):
        """Test that exporting a written container after adding a link with link_data=True creates external links."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        foofile2 = FooFile(buckets=[])

        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile2)

        manager = get_foo_buildmanager()
        with HDF5IO(self.paths[0], manager=manager, mode='r') as read_io1:
            self.ios.append(read_io1)  # track IO objects for tearDown
            read_foofile1 = read_io1.read()

            with HDF5IO(self.paths[1], manager=manager, mode='r') as read_io2:
                self.ios.append(read_io2)
                read_foofile2 = read_io2.read()

                # create a foo with link to existing dataset my_data (not in same file), add the foo to new foobucket
                # this should make an external link within the exported file
                foo2 = Foo('foo2', read_foofile1.buckets['bucket1'].foos['foo1'].my_data, "I am foo2", 17, 3.14)
                foobucket2 = FooBucket('bucket2', [foo2])
                read_foofile2.add_bucket(foobucket2)

                # also add link from foofile to new foo2.my_data dataset which is a link to foo1.my_data dataset
                # this should make an external link within the exported file
                read_foofile2.foofile_data = foo2.my_data

                with HDF5IO(self.paths[2], mode='w') as export_io:
                    export_io.export(src_io=read_io2, container=read_foofile2)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io1:
            self.ios.append(read_io1)  # track IO objects for tearDown
            read_foofile3 = read_io1.read()

            with HDF5IO(self.paths[2], manager=get_foo_buildmanager(), mode='r') as read_io2:
                self.ios.append(read_io2)  # track IO objects for tearDown
                read_foofile4 = read_io2.read()

                self.assertEqual(read_foofile4.buckets['bucket2'].foos['foo2'].my_data,
                                 read_foofile3.buckets['bucket1'].foos['foo1'].my_data)
                self.assertEqual(read_foofile4.foofile_data, read_foofile3.buckets['bucket1'].foos['foo1'].my_data)

        with File(self.paths[2], 'r') as f:
            self.assertEqual(f['buckets/bucket2/foo_holder/foo2/my_data'].file.filename, self.paths[0])
            self.assertEqual(f['foofile_data'].file.filename, self.paths[0])
            self.assertIsInstance(f.get('buckets/bucket2/foo_holder/foo2/my_data', getlink=True),
                                  h5py.ExternalLink)
            self.assertIsInstance(f.get('foofile_data', getlink=True), h5py.ExternalLink)

    def test_append_external_link_copy_data(self):
        """Test that exporting a written container after adding a link with link_data=False copies the data."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        foofile2 = FooFile(buckets=[])

        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile2)

        manager = get_foo_buildmanager()
        with HDF5IO(self.paths[0], manager=manager, mode='r') as read_io1:
            self.ios.append(read_io1)  # track IO objects for tearDown
            read_foofile1 = read_io1.read()

            with HDF5IO(self.paths[1], manager=manager, mode='r') as read_io2:
                self.ios.append(read_io2)
                read_foofile2 = read_io2.read()

                # create a foo with link to existing dataset my_data (not in same file), add the foo to new foobucket
                # this would normally make an external link but because link_data=False, data will be copied
                foo2 = Foo('foo2', read_foofile1.buckets['bucket1'].foos['foo1'].my_data, "I am foo2", 17, 3.14)
                foobucket2 = FooBucket('bucket2', [foo2])
                read_foofile2.add_bucket(foobucket2)

                # also add link from foofile to new foo2.my_data dataset which is a link to foo1.my_data dataset
                # this would normally make an external link but because link_data=False, data will be copied
                read_foofile2.foofile_data = foo2.my_data

                with HDF5IO(self.paths[2], mode='w') as export_io:
                    export_io.export(src_io=read_io2, container=read_foofile2, write_args={'link_data': False})

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io1:
            self.ios.append(read_io1)  # track IO objects for tearDown
            read_foofile3 = read_io1.read()

            with HDF5IO(self.paths[2], manager=get_foo_buildmanager(), mode='r') as read_io2:
                self.ios.append(read_io2)  # track IO objects for tearDown
                read_foofile4 = read_io2.read()

                # check that file can be read
                self.assertNotEqual(read_foofile4.buckets['bucket2'].foos['foo2'].my_data,
                                    read_foofile3.buckets['bucket1'].foos['foo1'].my_data)
                self.assertNotEqual(read_foofile4.foofile_data, read_foofile3.buckets['bucket1'].foos['foo1'].my_data)
                self.assertNotEqual(read_foofile4.foofile_data, read_foofile4.buckets['bucket2'].foos['foo2'].my_data)

        with File(self.paths[2], 'r') as f:
            self.assertEqual(f['buckets/bucket2/foo_holder/foo2/my_data'].file.filename, self.paths[2])
            self.assertEqual(f['foofile_data'].file.filename, self.paths[2])

    def test_export_simple_link_data(self):
        """Test simple exporting of data with a link with link_data=True links the data."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile([foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        # create new foofile with link from foo2.data to read foo1.data
        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io:
            read_foofile1 = read_io.read()
            foo2 = Foo('foo2', read_foofile1.buckets['bucket1'].foos['foo1'].my_data, "I am foo2", 17, 3.14)
            foobucket2 = FooBucket('bucket2', [foo2])
            foofile2 = FooFile([foobucket2])

            # also add link from foofile to new foo2.my_data dataset which is a link to foo1.my_data dataset
            # this should make an external link within the exported file
            foofile2.foofile_data = foo2.my_data

            with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='w') as write_io:
                write_io.write(foofile2)

        # read the data with the linked dataset, do not modify it, and export it
        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='r') as read_io:
            with HDF5IO(self.paths[2], mode='w') as export_io:
                export_io.export(src_io=read_io)

        # read the exported file and confirm that the dataset is linked to the correct foofile1
        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io1:
            self.ios.append(read_io1)  # track IO objects for tearDown
            read_foofile3 = read_io1.read()

            with HDF5IO(self.paths[2], manager=get_foo_buildmanager(), mode='r') as read_io2:
                self.ios.append(read_io2)  # track IO objects for tearDown
                read_foofile4 = read_io2.read()

                self.assertEqual(read_foofile4.buckets['bucket2'].foos['foo2'].my_data,
                                 read_foofile3.buckets['bucket1'].foos['foo1'].my_data)
                self.assertEqual(read_foofile4.foofile_data, read_foofile3.buckets['bucket1'].foos['foo1'].my_data)

        with File(self.paths[2], 'r') as f:
            self.assertEqual(f['buckets/bucket2/foo_holder/foo2/my_data'].file.filename, self.paths[0])
            self.assertEqual(f['foofile_data'].file.filename, self.paths[0])
            self.assertIsInstance(f.get('buckets/bucket2/foo_holder/foo2/my_data', getlink=True),
                                  h5py.ExternalLink)
            self.assertIsInstance(f.get('foofile_data', getlink=True), h5py.ExternalLink)

    def test_export_simple_link_data_false(self):
        """Test simple exporting of data with a link with link_data=False copies the data."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile([foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        # create new foofile with link from foo2.data to read foo1.data
        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io:
            read_foofile1 = read_io.read()
            foo2 = Foo('foo2', read_foofile1.buckets['bucket1'].foos['foo1'].my_data, "I am foo2", 17, 3.14)
            foobucket2 = FooBucket('bucket2', [foo2])
            foofile2 = FooFile([foobucket2])

            # also add link from foofile to new foo2.my_data dataset which is a link to foo1.my_data dataset
            # this should make an external link within the exported file
            foofile2.foofile_data = foo2.my_data

            with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='w') as write_io:
                write_io.write(foofile2)

        # read the data with the linked dataset, do not modify it, and export it
        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='r') as read_io:
            with HDF5IO(self.paths[2], mode='w') as export_io:
                export_io.export(src_io=read_io, write_args={'link_data': False})

        # read the exported file and confirm that the dataset is copied
        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io1:
            self.ios.append(read_io1)  # track IO objects for tearDown
            read_foofile3 = read_io1.read()

            with HDF5IO(self.paths[2], manager=get_foo_buildmanager(), mode='r') as read_io2:
                self.ios.append(read_io2)  # track IO objects for tearDown
                read_foofile4 = read_io2.read()

                # check that file can be read
                self.assertNotEqual(read_foofile4.buckets['bucket2'].foos['foo2'].my_data,
                                    read_foofile3.buckets['bucket1'].foos['foo1'].my_data)
                self.assertNotEqual(read_foofile4.foofile_data, read_foofile3.buckets['bucket1'].foos['foo1'].my_data)
                self.assertNotEqual(read_foofile4.foofile_data, read_foofile4.buckets['bucket2'].foos['foo2'].my_data)

        with File(self.paths[2], 'r') as f:
            self.assertEqual(f['buckets/bucket2/foo_holder/foo2/my_data'].file.filename, self.paths[2])
            self.assertEqual(f['foofile_data'].file.filename, self.paths[2])

    def test_export_simple_with_container_link_data_false(self):
        """Test simple exporting of data with a link with link_data=False copies the data."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile([foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        # create new foofile with link from foo2.data to read foo1.data
        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io:
            read_foofile1 = read_io.read()
            foo2 = Foo('foo2', read_foofile1.buckets['bucket1'].foos['foo1'].my_data, "I am foo2", 17, 3.14)
            foobucket2 = FooBucket('bucket2', [foo2])
            foofile2 = FooFile([foobucket2])

            # also add link from foofile to new foo2.my_data dataset which is a link to foo1.my_data dataset
            # this should make an external link within the exported file
            foofile2.foofile_data = foo2.my_data

            with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='w') as write_io:
                write_io.write(foofile2)

        # read the data with the linked dataset, do not modify it, and export it
        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='r') as read_io:
            read_foofile2 = read_io.read()
            with HDF5IO(self.paths[2], mode='w') as export_io:
                export_io.export(src_io=read_io, container=read_foofile2, write_args={'link_data': False})

        # read the exported file and confirm that the dataset is copied
        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io1:
            self.ios.append(read_io1)  # track IO objects for tearDown
            read_foofile3 = read_io1.read()

            with HDF5IO(self.paths[2], manager=get_foo_buildmanager(), mode='r') as read_io2:
                self.ios.append(read_io2)  # track IO objects for tearDown
                read_foofile4 = read_io2.read()

                # check that file can be read
                self.assertNotEqual(read_foofile4.buckets['bucket2'].foos['foo2'].my_data,
                                    read_foofile3.buckets['bucket1'].foos['foo1'].my_data)
                self.assertNotEqual(read_foofile4.foofile_data, read_foofile3.buckets['bucket1'].foos['foo1'].my_data)
                self.assertNotEqual(read_foofile4.foofile_data, read_foofile4.buckets['bucket2'].foos['foo2'].my_data)

        with File(self.paths[2], 'r') as f:
            self.assertEqual(f['buckets/bucket2/foo_holder/foo2/my_data'].file.filename, self.paths[2])
            self.assertEqual(f['foofile_data'].file.filename, self.paths[2])

    def test_export_io(self):
        """Test that exporting a written container using HDF5IO.export_io works."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io:
            HDF5IO.export_io(src_io=read_io, path=self.paths[1])

        self.assertTrue(os.path.exists(self.paths[1]))
        self.assertEqual(foofile.container_source, self.paths[0])

        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='r') as read_io:
            read_foofile = read_io.read()
            self.assertEqual(read_foofile.container_source, self.paths[1])
            self.assertContainerEqual(foofile, read_foofile, ignore_hdmf_attrs=True)

    def test_export_dset_refs(self):
        """Test that exporting a written container with a dataset of references works."""
        bazs = []
        num_bazs = 10
        for i in range(num_bazs):
            bazs.append(Baz(name='baz%d' % i))
        baz_data = BazData(name='baz_data1', data=bazs)
        bucket = BazBucket(name='bucket1', bazs=bazs.copy(), baz_data=baz_data)

        with HDF5IO(self.paths[0], manager=get_baz_buildmanager(), mode='w') as write_io:
            write_io.write(bucket)

        with HDF5IO(self.paths[0], manager=get_baz_buildmanager(), mode='r') as read_io:
            read_bucket1 = read_io.read()

            # NOTE: reference IDs might be the same between two identical files
            # adding a Baz with a smaller name should change the reference IDs on export
            new_baz = Baz(name='baz000')
            read_bucket1.add_baz(new_baz)

            with HDF5IO(self.paths[1], mode='w') as export_io:
                export_io.export(src_io=read_io, container=read_bucket1)

        with HDF5IO(self.paths[1], manager=get_baz_buildmanager(), mode='r') as read_io:
            read_bucket2 = read_io.read()

            # remove and check the appended child, then compare the read container with the original
            read_new_baz = read_bucket2.remove_baz('baz000')
            self.assertContainerEqual(new_baz, read_new_baz, ignore_hdmf_attrs=True)

            self.assertContainerEqual(bucket, read_bucket2, ignore_name=True, ignore_hdmf_attrs=True)
            for i in range(num_bazs):
                baz_name = 'baz%d' % i
                self.assertIs(read_bucket2.baz_data.data[i], read_bucket2.bazs[baz_name])

    def test_export_cpd_dset_refs(self):
        """Test that exporting a written container with a compound dataset with references works."""
        bazs = []
        baz_pairs = []
        num_bazs = 10
        for i in range(num_bazs):
            b = Baz(name='baz%d' % i)
            bazs.append(b)
            baz_pairs.append((i, b))
        baz_cpd_data = BazCpdData(name='baz_cpd_data1', data=baz_pairs)
        bucket = BazBucket(name='bucket1', bazs=bazs.copy(), baz_cpd_data=baz_cpd_data)

        with HDF5IO(self.paths[0], manager=get_baz_buildmanager(), mode='w') as write_io:
            write_io.write(bucket)

        with HDF5IO(self.paths[0], manager=get_baz_buildmanager(), mode='r') as read_io:
            read_bucket1 = read_io.read()

            # NOTE: reference IDs might be the same between two identical files
            # adding a Baz with a smaller name should change the reference IDs on export
            new_baz = Baz(name='baz000')
            read_bucket1.add_baz(new_baz)

            with HDF5IO(self.paths[1], mode='w') as export_io:
                export_io.export(src_io=read_io, container=read_bucket1)

        with HDF5IO(self.paths[1], manager=get_baz_buildmanager(), mode='r') as read_io:
            read_bucket2 = read_io.read()

            # remove and check the appended child, then compare the read container with the original
            read_new_baz = read_bucket2.remove_baz(new_baz.name)
            self.assertContainerEqual(new_baz, read_new_baz, ignore_hdmf_attrs=True)

            self.assertContainerEqual(bucket, read_bucket2, ignore_name=True, ignore_hdmf_attrs=True)
            for i in range(num_bazs):
                baz_name = 'baz%d' % i
                self.assertEqual(read_bucket2.baz_cpd_data.data[i][0], i)
                self.assertIs(read_bucket2.baz_cpd_data.data[i][1], read_bucket2.bazs[baz_name])

    def test_non_manager_container(self):
        """Test that exporting with a src_io without a manager raises an error."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        with DoNothingIO() as read_io:
            with HDF5IO(self.paths[1], mode='w') as export_io:
                msg = 'When a container is provided, src_io must have a non-None manager (BuildManager) property.'
                with self.assertRaisesWith(ValueError, msg):
                    export_io.export(src_io=read_io, container=foofile, write_args={'link_data': False})

    def test_non_HDF5_src_link_data_true(self):
        """Test that exporting with a src_io without a manager raises an error."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        with DoNothingIO(manager=get_foo_buildmanager()) as read_io:
            with HDF5IO(self.paths[1], mode='w') as export_io:
                msg = "Cannot export from non-HDF5 backend DoNothingIO to HDF5 with write argument link_data=True."
                with self.assertRaisesWith(UnsupportedOperation, msg):
                    export_io.export(src_io=read_io, container=foofile)

    def test_wrong_mode(self):
        """Test that exporting with a src_io without a manager raises an error."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        with HDF5IO(self.paths[0], mode='r') as read_io:
            with HDF5IO(self.paths[1], mode='a') as export_io:
                msg = "Cannot export to file %s in mode 'a'. Please use mode 'w'." % self.paths[1]
                with self.assertRaisesWith(UnsupportedOperation, msg):
                    export_io.export(src_io=read_io)

    def test_with_new_id(self):
        """Test that exporting with a src_io without a manager raises an error."""
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile([foobucket])

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='w') as write_io:
            write_io.write(foofile)

        with HDF5IO(self.paths[0], manager=get_foo_buildmanager(), mode='r') as read_io:
            data = read_io.read()
            original_id = data.object_id
            data.generate_new_id()
            with HDF5IO(self.paths[1], mode='w') as export_io:
                export_io.export(src_io=read_io, container=data)

        with HDF5IO(self.paths[1], manager=get_foo_buildmanager(), mode='r') as read_io:
            data = read_io.read()
            self.assertTrue(original_id != data.object_id)


class TestDatasetRefs(TestCase):

    def test_roundtrip(self):
        self.path = get_temp_filepath()
        bazs = []
        num_bazs = 10
        for i in range(num_bazs):
            bazs.append(Baz(name='baz%d' % i))
        baz_data = BazData(name='baz_data1', data=bazs)
        bucket = BazBucket(name='bucket1', bazs=bazs.copy(), baz_data=baz_data)

        with HDF5IO(self.path, manager=get_baz_buildmanager(), mode='w') as write_io:
            write_io.write(bucket)

        with HDF5IO(self.path, manager=get_baz_buildmanager(), mode='r') as read_io:
            read_bucket = read_io.read()

            self.assertContainerEqual(bucket, read_bucket, ignore_name=True)
            for i in range(num_bazs):
                baz_name = 'baz%d' % i
                self.assertIs(read_bucket.baz_data.data[i], read_bucket.bazs[baz_name])


class TestCpdDatasetRefs(TestCase):

    def test_roundtrip(self):
        self.path = get_temp_filepath()
        bazs = []
        baz_pairs = []
        num_bazs = 10
        for i in range(num_bazs):
            b = Baz(name='baz%d' % i)
            bazs.append(b)
            baz_pairs.append((i, b))
        baz_cpd_data = BazCpdData(name='baz_cpd_data1', data=baz_pairs)
        bucket = BazBucket(name='bucket1', bazs=bazs.copy(), baz_cpd_data=baz_cpd_data)

        with HDF5IO(self.path, manager=get_baz_buildmanager(), mode='w') as write_io:
            write_io.write(bucket)

        with HDF5IO(self.path, manager=get_baz_buildmanager(), mode='r') as read_io:
            read_bucket = read_io.read()

            self.assertContainerEqual(bucket, read_bucket, ignore_name=True)
            for i in range(num_bazs):
                baz_name = 'baz%d' % i
                self.assertEqual(read_bucket.baz_cpd_data.data[i][0], i)
                self.assertIs(read_bucket.baz_cpd_data.data[i][1], read_bucket.bazs[baz_name])


@unittest.skipIf(SKIP_ZARR_TESTS, "Skipping TestRoundTripHDF5withZarrInput because Zarr is not installed")
class TestWriteHDF5withZarrInput(TestCase):
    """
    Test saving data to HDF5 with a zarr.Array as the data
    """
    def setUp(self):
        self.manager = get_foo_buildmanager()
        self.path = get_temp_filepath()
        self.path = get_temp_filepath()
        self.zarr_path = tempfile.mkdtemp()
        self.io = None

    def tearDown(self):
        if self.io is not None:
            self.io.close()
        if os.path.exists(self.path):
            os.remove(self.path)
        if os.path.exists(self.zarr_path):
            shutil.rmtree(self.zarr_path)

    def test_roundtrip_basic(self):
        # Setup all the data we need
        zarr.save(self.zarr_path, np.arange(50))
        zarr_data = zarr.open(self.zarr_path, mode='r')
        foo1 = Foo(name='foo1',
                   my_data=zarr_data,
                   attr1="I am foo1",
                   attr2=17,
                   attr3=3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.path, manager=self.manager, mode='w') as io:
            io.write(foofile)

        with HDF5IO(self.path, manager=self.manager, mode='r') as io:
            read_foofile = io.read()
            self.assertListEqual(foofile.buckets['bucket1'].foos['foo1'].my_data[:].tolist(),
                                 read_foofile.buckets['bucket1'].foos['foo1'].my_data[:].tolist())

    def test_roundtrip_empty_dataset(self):
        zarr.save(self.zarr_path, np.asarray([]).astype('int64'))
        zarr_data = zarr.open(self.zarr_path, mode='r')
        foo1 = Foo('foo1', zarr_data, "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.path, manager=self.manager, mode='w') as io:
            io.write(foofile)

        with HDF5IO(self.path, manager=self.manager, mode='r') as io:
            read_foofile = io.read()
            self.assertListEqual([], read_foofile.buckets['bucket1'].foos['foo1'].my_data[:].tolist())

    def test_write_zarr_int32_dataset(self):
        base_data = np.arange(50).astype('int32')
        zarr.save(self.zarr_path, base_data)
        zarr_data = zarr.open(self.zarr_path, mode='r')
        io = HDF5IO(self.path, mode='a')
        self.io = io
        f = io._file
        io.write_dataset(f, DatasetBuilder(name='test_dataset', data=zarr_data, attributes={}))
        dset = f['test_dataset']
        self.assertTupleEqual(dset.shape, base_data.shape)
        self.assertEqual(dset.dtype, base_data.dtype)
        self.assertEqual(base_data.dtype, dset.dtype)
        self.assertListEqual(dset[:].tolist(),
                             base_data.tolist())

    def test_write_zarr_float32_dataset(self):
        base_data = np.arange(50).astype('float32')
        zarr.save(self.zarr_path, base_data)
        zarr_data = zarr.open(self.zarr_path, mode='r')
        io = HDF5IO(self.path, mode='a')
        self.io = io
        f = io._file
        io.write_dataset(f, DatasetBuilder(name='test_dataset', data=zarr_data, attributes={}))
        dset = f['test_dataset']
        self.assertTupleEqual(dset.shape, base_data.shape)
        self.assertEqual(dset.dtype, base_data.dtype)
        self.assertEqual(base_data.dtype, dset.dtype)
        self.assertListEqual(dset[:].tolist(),
                             base_data.tolist())

    def test_write_zarr_flen_utf8_dataset(self):
        # fixed length unicode zarr array
        base_data = np.array(['string1', 'string2'], dtype=str)
        zarr.save(self.zarr_path, base_data)
        zarr_data = zarr.open(self.zarr_path, mode='r')
        io = HDF5IO(self.path, mode='a')
        self.io = io
        f = io._file

        io.write_dataset(f, DatasetBuilder('test_dataset1', zarr_data))  # no dtype specified
        dset = f['test_dataset1']
        self.assertIs(dset.dtype.type, np.object_)
        self.assertEqual(h5py.check_dtype(vlen=dset.dtype), str)  # check that the dtype is str
        self.assertTupleEqual(dset.shape, (2,))
        np.testing.assert_array_equal(dset[:].astype(str), base_data)

        io.write_dataset(f, DatasetBuilder('test_dataset2', zarr_data, dtype="utf8"))  # utf8 dtype specified
        dset = f['test_dataset2']
        self.assertIs(dset.dtype.type, np.object_)
        self.assertEqual(h5py.check_dtype(vlen=dset.dtype), str)  # check that the dtype is str
        self.assertTupleEqual(dset.shape, (2,))
        np.testing.assert_array_equal(dset[:].astype(str), zarr_data[:])

        io.write_dataset(f, DatasetBuilder('test_dataset3', zarr_data, dtype="ascii"))  # ascii dtype specified
        dset = f['test_dataset3']
        self.assertIs(dset.dtype.type, np.object_)
        self.assertEqual(h5py.check_dtype(vlen=dset.dtype), bytes)  # check that the dtype is bytes
        self.assertTupleEqual(dset.shape, (2,))
        np.testing.assert_array_equal(dset[:].astype(str), zarr_data[:])

    def test_write_zarr_flen_ascii_dataset(self):
        # fixed length ascii zarr array
        base_data = np.array(['string1', 'string2'], dtype=bytes)
        zarr.save(self.zarr_path, base_data)
        zarr_data = zarr.open(self.zarr_path, mode='r')
        io = HDF5IO(self.path, mode='a')
        self.io = io
        f = io._file

        io.write_dataset(f, DatasetBuilder('test_dataset1', zarr_data))  # no dtype specified
        dset = f['test_dataset1']
        self.assertIs(dset.dtype.type, np.object_)
        self.assertEqual(h5py.check_dtype(vlen=dset.dtype), bytes)  # check that the dtype is bytes
        self.assertTupleEqual(dset.shape, (2,))
        np.testing.assert_array_equal(dset[:].astype(bytes), base_data)

        io.write_dataset(f, DatasetBuilder('test_dataset2', zarr_data, dtype="utf8"))  # utf8 dtype specified
        dset = f['test_dataset2']
        self.assertIs(dset.dtype.type, np.object_)
        self.assertEqual(h5py.check_dtype(vlen=dset.dtype), str)  # check that the dtype is str
        self.assertTupleEqual(dset.shape, (2,))
        np.testing.assert_array_equal(dset[:].astype(bytes), zarr_data[:])

        io.write_dataset(f, DatasetBuilder('test_dataset3', zarr_data, dtype="ascii"))  # ascii dtype specified
        dset = f['test_dataset3']
        self.assertIs(dset.dtype.type, np.object_)
        self.assertEqual(h5py.check_dtype(vlen=dset.dtype), bytes)  # check that the dtype is bytes
        self.assertTupleEqual(dset.shape, (2,))
        np.testing.assert_array_equal(dset[:].astype(bytes), zarr_data[:])

    def test_write_zarr_vlen_utf8_dataset(self):
        # variable length unicode zarr array
        base_data = np.array(['string1', 'string2'], dtype=str)
        zarr_data = zarr.create_array(self.zarr_path, shape=(2,), dtype=VariableLengthUTF8())
        zarr_data[:] = base_data
        io = HDF5IO(self.path, mode='a')
        self.io = io
        f = io._file

        io.write_dataset(f, DatasetBuilder('test_dataset1', zarr_data))  # no dtype specified
        dset = f['test_dataset1']
        self.assertIs(dset.dtype.type, np.object_)
        self.assertEqual(h5py.check_dtype(vlen=dset.dtype), str)  # check that the dtype is str
        self.assertTupleEqual(dset.shape, (2,))
        np.testing.assert_array_equal(dset[:].astype(str), base_data)

        io.write_dataset(f, DatasetBuilder('test_dataset2', zarr_data, dtype="utf8"))  # utf8 dtype specified
        dset = f['test_dataset2']
        self.assertIs(dset.dtype.type, np.object_)
        self.assertEqual(h5py.check_dtype(vlen=dset.dtype), str)  # check that the dtype is str
        self.assertTupleEqual(dset.shape, (2,))
        np.testing.assert_array_equal(dset[:].astype(str), zarr_data[:])

        io.write_dataset(f, DatasetBuilder('test_dataset3', zarr_data, dtype="ascii"))  # ascii dtype specified
        dset = f['test_dataset3']
        self.assertIs(dset.dtype.type, np.object_)
        self.assertEqual(h5py.check_dtype(vlen=dset.dtype), bytes)  # check that the dtype is bytes
        self.assertTupleEqual(dset.shape, (2,))
        np.testing.assert_array_equal(dset[:].astype(str), zarr_data[:])

    def test_write_zarr_vlen_ascii_dataset(self):
        # variable length ascii zarr array
        base_data = np.array(['string1', 'string2'], dtype=bytes)
        zarr_data = zarr.create_array(self.zarr_path, shape=(2,), dtype=VariableLengthBytes())
        zarr_data[:] = base_data
        io = HDF5IO(self.path, mode='a')
        self.io = io
        f = io._file

        io.write_dataset(f, DatasetBuilder('test_dataset1', zarr_data))  # no dtype specified
        dset = f['test_dataset1']
        self.assertIs(dset.dtype.type, np.object_)
        self.assertEqual(h5py.check_dtype(vlen=dset.dtype), bytes)  # check that the dtype is bytes
        self.assertTupleEqual(dset.shape, (2,))
        np.testing.assert_array_equal(dset[:].astype(bytes), base_data)

        io.write_dataset(f, DatasetBuilder('test_dataset2', zarr_data, dtype="utf8"))  # utf8 dtype specified
        dset = f['test_dataset2']
        self.assertIs(dset.dtype.type, np.object_)
        self.assertEqual(h5py.check_dtype(vlen=dset.dtype), str)  # check that the dtype is str
        self.assertTupleEqual(dset.shape, (2,))
        np.testing.assert_array_equal(dset[:].astype(bytes), zarr_data[:])

        io.write_dataset(f, DatasetBuilder('test_dataset3', zarr_data, dtype="ascii"))  # ascii dtype specified
        dset = f['test_dataset3']
        self.assertIs(dset.dtype.type, np.object_)
        self.assertEqual(h5py.check_dtype(vlen=dset.dtype), bytes)  # check that the dtype is bytes
        self.assertTupleEqual(dset.shape, (2,))
        np.testing.assert_array_equal(dset[:].astype(bytes), zarr_data[:])

    def test_write_zarr_dataset_chunks(self):
        """Test that the chunk shape of a zarr array is kept, unless the array is stored as one chunk."""
        cases = (
            # zarr shape, zarr chunks, expected HDF5 chunks
            ((50, 4), (10, 2), (10, 2)),
            ((50, 4), (10, 100), (10, 4)),  # HDF5 chunks cannot be larger than the dataset
            ((50, 4), (50, 4), None),
            ((50, 4), (100, 100), None),
            ((0, 4), (10, 2), None),
        )
        with HDF5IO(self.path, mode='w') as io:
            for i, (shape, chunks, expected) in enumerate(cases):
                with self.subTest(shape=shape, chunks=chunks):
                    data = np.arange(np.prod(shape)).reshape(shape)
                    zarr_data = zarr.create_array(os.path.join(self.zarr_path, str(i)), shape=shape, chunks=chunks,
                                                  dtype=data.dtype)
                    zarr_data[...] = data
                    io.write_dataset(io._file, DatasetBuilder(f'test_dataset{i}', zarr_data))
                    dset = io._file[f'test_dataset{i}']
                    self.assertEqual(dset.chunks, expected)
                    np.testing.assert_array_equal(dset[:], data)

    def test_write_zarr_dataset_chunks_too_large(self):
        """Test that the chunk shape of a zarr array is ignored if the chunks are too large for HDF5."""
        zarr_data = zarr.create_array(self.zarr_path, shape=(50,), chunks=(10,), dtype='int64')
        with HDF5IO(self.path, mode='w') as io:
            for max_nbytes, expected in ((80, (10,)), (79, None)):
                with self.subTest(max_nbytes=max_nbytes):
                    with patch('hdmf.backends.hdf5.h5tools.MAX_CHUNK_NBYTES', max_nbytes):
                        io.write_dataset(io._file, DatasetBuilder(f'test_dataset{max_nbytes}', zarr_data))
                    self.assertEqual(io._file[f'test_dataset{max_nbytes}'].chunks, expected)

    def test_write_zarr_dataset_chunks_override(self):
        """Test that a chunk shape set with H5DataIO takes precedence over the one of the zarr array."""
        zarr_data = zarr.create_array(self.zarr_path, shape=(50,), chunks=(10,), dtype='int64')
        with HDF5IO(self.path, mode='w') as io:
            io.write_dataset(io._file, DatasetBuilder('test_dataset', H5DataIO(zarr_data, chunks=(25,))))
            self.assertEqual(io._file['test_dataset'].chunks, (25,))

    def test_write_zarr_dataset_compress_gzip(self):
        base_data = np.arange(50).astype('float32')
        zarr.save(self.zarr_path, base_data)
        zarr_data = zarr.open(self.zarr_path, mode='r')
        a = H5DataIO(zarr_data,
                     compression='gzip',
                     compression_opts=5,
                     shuffle=True,
                     fletcher32=True)
        io = HDF5IO(self.path, mode='a')
        self.io = io
        f = io._file
        io.write_dataset(f, DatasetBuilder('test_dataset', a, attributes={}))
        dset = f['test_dataset']
        self.assertTrue(np.all(dset[:] == a.data))
        self.assertEqual(dset.compression, 'gzip')
        self.assertEqual(dset.compression_opts, 5)
        self.assertEqual(dset.shuffle, True)
        self.assertEqual(dset.fletcher32, True)


class HDF5IOEmptyDataset(TestCase):
    """ Test if file does not exist, write in mode (w, w-, x, a) is ok """

    def setUp(self):
        self.manager = get_foo_buildmanager()
        self.path = get_temp_filepath()
        self.path2 = get_temp_filepath()

    def tearDown(self):
        if os.path.exists(self.path):
            os.remove(self.path)
        if os.path.exists(self.path2):
            os.remove(self.path2)

    def test_write_empty_dataset(self):
        dataio = H5DataIO(shape=(5,), dtype=int)
        foo = Foo('foo1', dataio, "I am foo1", 17, 3.14)
        bucket = FooBucket('bucket1', [foo])
        foofile = FooFile(buckets=[bucket])

        with HDF5IO(self.path, manager=self.manager, mode='w') as io:
            io.write(foofile)

            self.assertIs(foo.my_data, dataio)
            self.assertIsNotNone(foo.my_data.dataset)
            self.assertIsInstance(foo.my_data.dataset, h5py.Dataset)
            np.testing.assert_array_equal(foo.my_data.dataset, np.zeros(5, dtype=int))

    def test_overwrite_dataset(self):
        dataio = H5DataIO(shape=(5,), dtype=int)
        foo = Foo('foo1', dataio, "I am foo1", 17, 3.14)
        bucket = FooBucket('bucket1', [foo])
        foofile = FooFile(buckets=[bucket])

        with HDF5IO(self.path, manager=self.manager, mode='w') as io:
            io.write(foofile)

        with self.assertRaisesRegex(ValueError, 'Cannot overwrite H5DataIO.dataset'):
            with HDF5IO(self.path2, manager=self.manager, mode='w') as io:
                io.write(foofile)


class HDF5IOClassmethodTests(TestCase):

    def setUp(self):
        self.path = get_temp_filepath()
        self.f = h5py.File(self.path, 'w')

    def tearDown(self):
        self.f.close()
        if os.path.exists(self.path):
            os.remove(self.path)

    def test_setup_empty_dset(self):
        dset = HDF5IO.__setup_empty_dset__(self.f, 'foo', {'shape': (3, 3), 'dtype': 'float'})
        self.assertEqual(dset.name, '/foo')
        self.assertTupleEqual(dset.shape, (3, 3))
        self.assertIs(dset.dtype.type, np.float32)

    def test_setup_empty_dset_req_args(self):
        with self.assertRaisesRegex(ValueError, 'Cannot setup empty dataset /foo without dtype'):
            HDF5IO.__setup_empty_dset__(self.f, 'foo', {'shape': (3, 3)})

        with self.assertRaisesRegex(ValueError, 'Cannot setup empty dataset /foo without shape'):
            HDF5IO.__setup_empty_dset__(self.f, 'foo', {'dtype': np.float32})

    def test_setup_empty_dset_create_exception(self):
        HDF5IO.__setup_empty_dset__(self.f, 'foo', {'shape': (3, 3), 'dtype': 'float'})
        with self.assertRaisesRegex(Exception, "Could not create dataset foo in /"):
            HDF5IO.__setup_empty_dset__(self.f, 'foo', {'shape': (3, 3), 'dtype': 'float'})

    def test_get_type_0d_ndarray(self):
        """Regression: get_type should handle 0-d ndarrays.

        The Python array API standard requires reductions (mean, sum, etc.)
        to return 0-d arrays, not scalars. When results from array-API-
        conforming libraries (zarr v3, cupy, etc.) are converted to numpy
        via np.asarray(), the result is a 0-d ndarray. A 0-d ndarray has
        __len__ defined but len() raises TypeError, which previously
        crashed get_type. We use np.asarray(scalar) to produce a 0-d
        ndarray without requiring any array library as a test dependency.
        """
        zero_d = np.asarray(3.14)
        self.assertIsInstance(zero_d, np.ndarray)
        self.assertEqual(zero_d.ndim, 0)
        result = HDF5IO.get_type(zero_d)
        self.assertIs(result, np.float64)

    def test_get_type_0d_ndarray_strings(self):
        """Zarr v3 returns 0-d arrays from data[0]. A 0-d array of strings, bytes or objects
        has an unsized numpy type that h5py cannot create a dataset from, so get_type uses
        the Python value it holds."""
        array_with_unicode_string = np.asarray("a")  # kind U
        array_with_bytes = np.asarray(b"a")  # kind S
        object_array_with_bytes = np.asarray(b"a", dtype=object)  # kind O
        object_array_with_unicode_string = np.asarray("a", dtype=object)  # kind O

        self.assertIs(HDF5IO.get_type([array_with_unicode_string]), H5_TEXT)
        self.assertIs(HDF5IO.get_type([array_with_bytes]), H5_BINARY)
        self.assertIs(HDF5IO.get_type([object_array_with_bytes]), H5_BINARY)
        self.assertIs(HDF5IO.get_type([object_array_with_unicode_string]), H5_TEXT)


class H5DataIOTests(TestCase):

    def _bad_arg_cm(self):
        return self.assertRaisesRegex(ValueError, "Must specify 'dtype' and 'shape' "
                                                  "if not specifying 'data'")

    def test_dataio_bad_args(self):
        with self._bad_arg_cm():
            H5DataIO(shape=(10, 10))
        with self._bad_arg_cm():
            H5DataIO(dtype=int)
        with self.assertWarnsRegex(UserWarning, "Argument 'dtype' is ignored when 'data' is specified"):
            H5DataIO(data=np.zeros((10, 10)), dtype=int)
        with self.assertWarnsRegex(UserWarning, "Argument 'shape' is ignored when 'data' is specified"):
            H5DataIO(data=np.zeros((10, 10)), shape=(10, 10))

    @unittest.skipIf(SKIP_ZARR_TESTS, "Zarr is not installed")
    def test_dataio_zarr_array(self):
        """Zarr v3 arrays are not iterable, so they are accepted as array data."""
        data = zarr.array(np.arange(10))
        dataio = H5DataIO(data=data, compression="gzip")
        self.assertIs(dataio.data, data)

    def test_dataio_len(self):
        dataio = H5DataIO(shape=(10, 10), dtype=int)
        self.assertEqual(len(dataio), 10)

    def test_dataio_shape_then_data(self):
        dataio = H5DataIO(shape=(10, 10), dtype=int)
        with self.assertRaisesRegex(ValueError, "Setting data when dtype and shape are not None is not supported"):
            dataio.data = list()

    def test_dataio_maxshape(self):
        dataio = H5DataIO(data=np.arange(10), maxshape=(None,))
        self.assertEqual(dataio.maxshape, (None,))

    def test_dataio_maxshape_from_data(self):
        dataio = H5DataIO(data=[1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
        self.assertEqual(dataio.maxshape, (10,))


def test_hdf5io_can_read():
    assert not HDF5IO.can_read("not_a_file")
    assert HDF5IO.can_read("tests/unit/back_compat_tests/1.0.5.h5")
    assert not HDF5IO.can_read(__file__)  # this file is not an HDF5 file


class TestContainerSetDataIO(TestCase):

    def setUp(self) -> None:
        class ContainerWithData(Container):
            __fields__ = ('data1', 'data2')

            @docval(
                {"name": "name", "doc": "name", "type": str},
                {'name': 'data1', 'doc': 'field1 doc', 'type': list},
                {'name': 'data2', 'doc': 'field2 doc', 'type':  list, 'default': None}
            )
            def __init__(self, **kwargs):
                super().__init__(name=kwargs["name"])
                self.data1 = kwargs["data1"]
                self.data2 = kwargs["data2"]

        self.obj = ContainerWithData("name", [1, 2, 3, 4, 5], None)
        self.file_path = get_temp_filepath()

    def tearDown(self):
        if os.path.exists(self.file_path):
            os.remove(self.file_path)

    def test_set_data_io(self):
        self.obj.set_data_io("data1", H5DataIO, data_io_kwargs=dict(chunks=True))
        assert isinstance(self.obj.data1, H5DataIO)
        assert self.obj.data1.io_settings["chunks"]

    def test_fail_set_data_io(self):
        """Attempt to set a DataIO for a dataset that is missing."""
        with self.assertRaisesWith(ValueError, "data2 is None and cannot be wrapped in a DataIO class"):
            self.obj.set_data_io("data2", H5DataIO, data_io_kwargs=dict(chunks=True))

    def test_set_data_io_h5py_dataset(self):
        file = File(self.file_path, 'w')
        data = file.create_dataset('data', data=[1, 2, 3, 4, 5], chunks=(3,))
        class ContainerWithData(Container):
            __fields__ = ('data',)

            @docval(
                {"name": "name", "doc": "name", "type": str},
                {'name': 'data', 'doc': 'field1 doc', 'type': h5py.Dataset},
            )
            def __init__(self, **kwargs):
                super().__init__(name=kwargs["name"])
                self.data = kwargs["data"]

        container = ContainerWithData("name", data)
        container.set_data_io(
            "data",
            H5DataIO,
            data_io_kwargs=dict(chunks=(2,)),
            data_chunk_iterator_class=DataChunkIterator,
        )

        self.assertIsInstance(container.data, H5DataIO)
        self.assertEqual(container.data.io_settings["chunks"], (2,))
        file.close()

class TestDataSetDataIO(TestCase):

    def setUp(self):
        class MyData(Data):
            pass

        self.data = MyData("my_data", [1, 2, 3])
        self.file_path = get_temp_filepath()

    def tearDown(self):
        if os.path.exists(self.file_path):
            os.remove(self.file_path)

    def test_set_data_io(self):
        self.data.set_data_io(H5DataIO, dict(chunks=True))
        assert isinstance(self.data.data, H5DataIO)
        assert self.data.data.io_settings["chunks"]

    def test_set_data_io_h5py_dataset(self):
        file = File(self.file_path, 'w')
        data = file.create_dataset('data', data=[1, 2, 3, 4, 5], chunks=(3,))
        class MyData(Data):
            pass

        my_data = MyData("my_data", data)
        my_data.set_data_io(
            H5DataIO,
            data_io_kwargs=dict(chunks=(2,)),
            data_chunk_iterator_class=DataChunkIterator,
        )

        self.assertIsInstance(my_data.data, H5DataIO)
        self.assertEqual(my_data.data.io_settings["chunks"], (2,))
        file.close()


class TestExpand(TestCase):
    def setUp(self):
        self.manager = get_foo_buildmanager()
        self.path = get_temp_filepath()

    def tearDown(self):
        if os.path.exists(self.path):
            os.remove(self.path)

    def test_expand_false(self):
        # Setup all the data we need
        foo1 = Foo('foo1', [1, 2, 3, 4, 5], "I am foo1", 17, 3.14)
        foobucket = FooBucket('bucket1', [foo1])
        foofile = FooFile(buckets=[foobucket])

        with HDF5IO(self.path, manager=self.manager, mode='w') as io:
            io.write(foofile, expandable=[])

        with HDF5IO(self.path, manager=self.manager, mode='r') as io:
            read_foofile = io.read()
            self.assertListEqual(foofile.buckets['bucket1'].foos['foo1'].my_data,
                                 read_foofile.buckets['bucket1'].foos['foo1'].my_data[:].tolist())
            self.assertEqual(get_data_shape(read_foofile.buckets['bucket1'].foos['foo1'].my_data),
                            (5,))

    def test_multi_shape_no_labels(self):
        qux = QuxData(name='my_qux', data=[[1, 2, 3], [4, 5, 6]])
        quxbucket = QuxBucket('bucket1', qux)

        manager = get_qux_buildmanager([[None, None], [None, 3]])

        with HDF5IO(self.path, manager=manager, mode='w') as io:
            io.write(quxbucket, expandable=['QuxData'])

        with HDF5IO(self.path, manager=manager, mode='r') as io:
            read_quxbucket = io.read()
            self.assertEqual(read_quxbucket.qux_data.data.maxshape, (None, 3))

    def test_expand_set_shape(self):
        qux = QuxData(name='my_qux', data=[[1, 2, 3], [4, 5, 6]])
        quxbucket = QuxBucket('bucket1', qux)

        manager = get_qux_buildmanager([None, 3])

        with HDF5IO(self.path, manager=manager, mode='w') as io:
            io.write(quxbucket, expandable=['QuxData'])

        with HDF5IO(self.path, manager=manager, mode='r+') as io:
            read_quxbucket = io.read()
            read_quxbucket.qux_data.append([7, 8, 9])

            expected = np.array([[1, 2, 3],
                                 [4, 5, 6],
                                 [7, 8, 9]])
            npt.assert_array_equal(read_quxbucket.qux_data.data[:], expected)
            self.assertEqual(read_quxbucket.qux_data.data.maxshape, (None, 3))


class TestComputeChunkShape(TestCase):

    def test_target_chunk_size(self):
        """Computed chunks should be close to the target size."""
        # 10000x100 float64: 8 bytes/element, target 4 MB
        shape = (10000, 100)
        chunks = HDF5IO.compute_default_chunk_shape(shape, np.float64)
        chunk_bytes = np.prod(chunks) * np.dtype(np.float64).itemsize
        self.assertGreater(chunk_bytes, 1 * 1024 * 1024)  # > 1 MB
        self.assertLessEqual(chunk_bytes, 8 * 1024 * 1024)  # <= 8 MB
        # Second dimension should be preserved
        self.assertEqual(chunks[1], 100)

    def test_small_dataset_uses_data_shape(self):
        """Datasets smaller than the target should use their full shape as chunks."""
        shape = (100,)
        chunks = HDF5IO.compute_default_chunk_shape(shape, np.float64)
        self.assertEqual(chunks, (100,))

    def test_empty_dataset(self):
        """Empty datasets should get chunk shape with 1 in first dimension."""
        shape = (0,)
        chunks = HDF5IO.compute_default_chunk_shape(shape, np.int32)
        self.assertEqual(chunks, (1,))

    def test_zero_trailing_dimension_falls_back(self):
        """A zero-length trailing dimension can't be chunked by us — fall back to h5py auto-chunking."""
        # bytes_per_row == 0 branch: product of trailing dims is 0
        shape = (10, 0, 5)
        chunks = HDF5IO.compute_default_chunk_shape(shape, np.float64)
        self.assertIs(chunks, True)

    def test_1d_large(self):
        """Large 1D dataset should get chunks targeting ~4 MB."""
        shape = (10_000_000,)
        chunks = HDF5IO.compute_default_chunk_shape(shape, np.float64)
        chunk_bytes = chunks[0] * 8
        self.assertGreater(chunk_bytes, 2 * 1024 * 1024)
        self.assertLessEqual(chunk_bytes, 8 * 1024 * 1024)

    def test_custom_target(self):
        """Custom target_chunk_bytes should be respected."""
        shape = (10_000_000,)
        chunks = HDF5IO.compute_default_chunk_shape(shape, np.float64, target_chunk_bytes=16 * 1024 * 1024)
        chunk_bytes = chunks[0] * 8
        self.assertGreater(chunk_bytes, 8 * 1024 * 1024)
        self.assertLessEqual(chunk_bytes, 32 * 1024 * 1024)

    def test_large_trailing_dims_get_split(self):
        """When a single first-dim slice exceeds the target, trailing dims are reduced."""
        # (1000, 4096, 4096) uint16 -> a single (1, 4096, 4096) slice is 32 MB, way over target
        shape = (1000, 4096, 4096)
        chunks = HDF5IO.compute_default_chunk_shape(shape, np.uint16)
        chunk_bytes = int(np.prod(chunks)) * np.dtype(np.uint16).itemsize
        # Should stay within the recommended 2-16 MB range, not balloon to 32 MB
        self.assertLessEqual(chunk_bytes, 8 * 1024 * 1024)
        self.assertGreater(chunk_bytes, 1 * 1024 * 1024)
        # First dim must stay at 1 since even one full slice was already over target
        self.assertEqual(chunks[0], 1)


class TestDefaultExpandable(H5RoundTripMixin, TestCase):
    """Test that VectorData, VectorIndex, and ElementIdentifiers datasets are expandable by default."""

    def setUpContainer(self):
        table = DynamicTable(name='table0', description='an example table')
        table.add_column(name='foo', description='an int column')
        table.add_column(name='bar', description='an indexed column', index=True)
        table.add_row(foo=1, bar=[1, 2, 3])
        table.add_row(foo=2, bar=[4, 5])
        return table

    def test_roundtrip(self):
        super().test_roundtrip()

        with h5py.File(self.filename, 'r') as f:
            # VectorData columns should be expandable (maxshape has None in first dim)
            self.assertEqual(f['foo'].maxshape, (None,))
            self.assertIsNotNone(f['foo'].chunks)

            # VectorIndex columns should be expandable
            self.assertEqual(f['bar_index'].maxshape, (None,))
            self.assertIsNotNone(f['bar_index'].chunks)

            # Indexed VectorData should be expandable
            self.assertEqual(f['bar'].maxshape, (None,))
            self.assertIsNotNone(f['bar'].chunks)

            # ElementIdentifiers (id column) should be expandable
            self.assertEqual(f['id'].maxshape, (None,))
            self.assertIsNotNone(f['id'].chunks)


class TestDefaultExpandableWithReferences(H5RoundTripMixin, TestCase):
    """Test that a VectorData column of references is expandable by default."""

    def setUpContainer(self):
        group1 = Container('group1')
        group2 = Container('group2')

        table = DynamicTable(name='table0', description='an example table')
        table.add_column(name='ref', description='a reference column')
        table.add_row(ref=group1)
        table.add_row(ref=group2)

        multi = SimpleMultiContainer(name='multi')
        multi.add_container(group1)
        multi.add_container(group2)
        multi.add_container(table)
        return multi

    def test_roundtrip(self):
        super().test_roundtrip()

        with h5py.File(self.filename, 'r') as f:
            ref_ds = f['table0/ref']
            self.assertEqual(ref_ds.maxshape, (None,))
            self.assertIsNotNone(ref_ds.chunks)
            # Reference dtype should not bypass the expandable branch.
            self.assertTrue(h5py.check_ref_dtype(ref_ds.dtype))
            # Stored refs resolve to the expected target groups.
            self.assertIsInstance(ref_ds[0], h5py.Reference)
            self.assertEqual(f[ref_ds[0]].name, '/group1')
            self.assertEqual(f[ref_ds[1]].name, '/group2')


class TestDefaultExpandableWithTableReferences(H5RoundTripMixin, TestCase):
    """Test that a VectorData column of references to DynamicTables is written 1D and expandable.

    A DynamicTable is ``len()``/index-able, so inferring the reference column's shape by recursing
    into the referenced tables reports a spurious higher-rank shape, producing a maxshape whose rank
    does not match the 1D reference dataset the backend writes. Regression test: the shape must be
    taken from the reference array (1D), not the referenced tables.
    """

    def setUpContainer(self):
        target1 = DynamicTable(name='target1', description='a referenced table')
        target1.add_column(name='x', description='a column')
        target1.add_row(x=1.0)
        target2 = DynamicTable(name='target2', description='another referenced table')
        target2.add_column(name='x', description='a column')
        target2.add_row(x=2.0)

        table = DynamicTable(name='table0', description='an example table')
        table.add_column(name='ref', description='a reference column to whole tables')
        table.add_row(ref=target1)
        table.add_row(ref=target2)

        multi = SimpleMultiContainer(name='multi')
        multi.add_container(target1)
        multi.add_container(target2)
        multi.add_container(table)
        return multi

    def test_roundtrip(self):
        super().test_roundtrip()

        with h5py.File(self.filename, 'r') as f:
            ref_ds = f['table0/ref']
            self.assertEqual(ref_ds.maxshape, (None,))
            self.assertIsNotNone(ref_ds.chunks)
            self.assertTrue(h5py.check_ref_dtype(ref_ds.dtype))
            # Stored refs resolve to the expected target tables.
            self.assertIsInstance(ref_ds[0], h5py.Reference)
            self.assertEqual(f[ref_ds[0]].name, '/target1')
            self.assertEqual(f[ref_ds[1]].name, '/target2')


class TestDefaultExpandableExplicitOverride(H5RoundTripMixin, TestCase):
    """Test that explicit H5DataIO settings are not overridden by the default expandable behavior."""

    def setUpContainer(self):
        # User explicitly sets maxshape — should be respected
        foo = VectorData(
            name='foo',
            description='a column with explicit maxshape',
            data=H5DataIO(data=[1, 2, 3], maxshape=(10,)),
        )
        table = DynamicTable(name='table0', description='an example table', columns=[foo])
        return table

    def test_roundtrip(self):
        super().test_roundtrip()

        with h5py.File(self.filename, 'r') as f:
            # User's explicit maxshape should be preserved, not overridden
            self.assertEqual(f['foo'].maxshape, (10,))


class TestExpandableArg(TestCase):
    """Test explicit values of the `expandable` argument to HDF5IO.write."""

    def setUp(self):
        self.filename = get_temp_filepath()

    def tearDown(self):
        remove_test_file(self.filename)

    def _make_table(self):
        table = DynamicTable(name='table0', description='an example table')
        table.add_column(name='foo', description='an int column')
        table.add_row(foo=1)
        table.add_row(foo=2)
        return table

    def test_empty_disables_expansion(self):
        with HDF5IO(self.filename, manager=get_manager(), mode='w') as io:
            io.write(self._make_table(), expandable=[])

        with h5py.File(self.filename, 'r') as f:
            # With an empty expandable list, non-scalar datasets get a fixed shape, not (None,).
            self.assertEqual(f['foo'].maxshape, (2,))
            self.assertEqual(f['id'].maxshape, (2,))

    def test_custom_list_expands_only_listed(self):
        with HDF5IO(self.filename, manager=get_manager(), mode='w') as io:
            io.write(self._make_table(), expandable=['VectorData'])

        with h5py.File(self.filename, 'r') as f:
            # VectorData column 'foo' is in the list → expandable.
            self.assertEqual(f['foo'].maxshape, (None,))
            # ElementIdentifiers 'id' is NOT in the list → fixed shape.
            self.assertEqual(f['id'].maxshape, (2,))

    def test_bool_raises_type_error(self):
        """Passing the old boolean API must fail loudly, per the 5.2.0 breaking change."""
        with HDF5IO(self.filename, manager=get_manager(), mode='w') as io:
            with self.assertRaises(TypeError):
                io.write(self._make_table(), expandable=True)
            with self.assertRaises(TypeError):
                io.write(self._make_table(), expandable=False)


class TestDefaultExpandableSubclasses(TestCase):
    """Test that subclasses of VectorData and ElementIdentifiers are expandable by default."""

    def setUp(self):
        self.test_dir = tempfile.mkdtemp()

        custom_ei_spec = DatasetSpec(
            data_type_def='CustomElementIdentifiers',
            data_type_inc='ElementIdentifiers',
            doc='a custom ElementIdentifiers subclass',
        )
        custom_vd_spec = DatasetSpec(
            data_type_def='CustomVectorData',
            data_type_inc='VectorData',
            doc='a custom VectorData subclass',
        )

        self.type_map = get_type_map()
        create_load_namespace_yaml(
            namespace_name=CORE_NAMESPACE,
            specs=[custom_ei_spec, custom_vd_spec],
            output_dir=self.test_dir,
            incl_types={'hdmf-common': ['ElementIdentifiers', 'VectorData', 'DynamicTable']},
            type_map=self.type_map,
        )
        self.manager = BuildManager(self.type_map)

        self.CustomElementIdentifiers = self.type_map.get_dt_container_cls(
            'CustomElementIdentifiers', CORE_NAMESPACE
        )
        self.CustomVectorData = self.type_map.get_dt_container_cls(
            'CustomVectorData', CORE_NAMESPACE
        )

        self.filename = os.path.join(self.test_dir, 'test_expandable_subclasses.h5')

    def tearDown(self):
        shutil.rmtree(self.test_dir)

    def test_subclasses_are_expandable(self):
        custom_ids = self.CustomElementIdentifiers(name='id', data=[10, 20])
        custom_col = self.CustomVectorData(
            name='custom_col', description='a custom column', data=[1.0, 2.0]
        )
        table = DynamicTable(
            name='table0',
            description='an example table',
            id=custom_ids,
            columns=[custom_col],
        )

        with HDF5IO(self.filename, manager=self.manager, mode='w') as write_io:
            write_io.write(table)

        with h5py.File(self.filename, 'r') as f:
            # ElementIdentifiers subclass (id) should be expandable
            self.assertEqual(f['id'].maxshape, (None,))
            self.assertIsNotNone(f['id'].chunks)
            # VectorData subclass (custom_col) should be expandable
            self.assertEqual(f['custom_col'].maxshape, (None,))
            self.assertIsNotNone(f['custom_col'].chunks)


class TestHDMFIOFinalizer(TestCase):
    """The IO finalizer surfaces an unclosed IO without a blocking close.

    close() can acquire a lock that a garbage-collection finalizer must not block on, so
    __del__ warns instead of closing. Cleanup of a still-open IO is deferred to an atexit
    handler that runs on the main thread.
    """

    def setUp(self):
        self.manager = get_foo_buildmanager()
        self.path = get_temp_filepath()

    def tearDown(self):
        if os.path.exists(self.path):
            os.remove(self.path)

    def test_del_warns_when_still_open(self):
        io = HDF5IO(self.path, manager=self.manager, mode='w')
        with warnings.catch_warnings(record=True) as recorded:
            warnings.simplefilter("always")
            del io
            gc.collect()
        resource_warnings = [w for w in recorded if issubclass(w.category, ResourceWarning)]
        self.assertEqual(len(resource_warnings), 1)
        self.assertIn("was not closed", str(resource_warnings[0].message))

    def test_del_does_not_warn_after_close(self):
        io = HDF5IO(self.path, manager=self.manager, mode='w')
        io.close()
        with warnings.catch_warnings(record=True) as recorded:
            warnings.simplefilter("always")
            del io
            gc.collect()
        resource_warnings = [w for w in recorded if issubclass(w.category, ResourceWarning)]
        self.assertEqual(len(resource_warnings), 0)

    def test_open_io_registered_for_atexit_cleanup(self):
        import hdmf.backends.io as io_module

        # Isolate the registry so the simulated cleanup only touches the IO created here,
        # not IOs left open by other tests (which would couple test order and mask leaks).
        original_open_ios = io_module._open_ios
        io_module._open_ios = weakref.WeakSet()
        try:
            io = HDF5IO(self.path, manager=self.manager, mode='w')
            self.assertIn(io, io_module._open_ios)
            self.assertTrue(io.is_open())
            io_module._close_open_ios()  # simulate interpreter-exit cleanup
            self.assertFalse(io.is_open())
        finally:
            io_module._open_ios = original_open_ios
