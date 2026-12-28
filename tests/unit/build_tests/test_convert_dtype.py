from datetime import datetime, date
import numpy as np
import h5py
import unittest

from hdmf.backends.hdf5 import H5DataIO
from hdmf.build import ObjectMapper, BuildManager, TypeMap
from hdmf.container import Container
from hdmf.data_utils import DataChunkIterator
from hdmf.spec import DatasetSpec, RefSpec, DtypeSpec
from hdmf.testing import TestCase
from hdmf.utils import ZARR_INSTALLED, StrDataset

H5PY_3 = h5py.__version__.startswith('3')
NUMPY_2 = int(np.__version__.split('.')[0]) >= 2


class DataContainer(Container):

    def __init__(self, data):
        super().__init__(name='test_container')
        self.data = data


class TestConvertDtype(TestCase):

    def test_value_none(self):
        spec = DatasetSpec('an example dataset', 'int', name='data')
        self.assertTupleEqual(ObjectMapper.convert_dtype(spec, None), (None, 'int'))

        spec = DatasetSpec('an example dataset', RefSpec(reftype='object', target_type='int'), name='data')
        self.assertTupleEqual(ObjectMapper.convert_dtype(spec, None), (None, 'object'))

    # do full matrix test of given value x and spec y, what does convert_dtype return?
    def test_convert_to_64bit_spec(self):
        """
        Test that if given any value for a spec with a 64-bit dtype, convert_dtype will convert to the spec type.
        Also test that if the given value is not the same as the spec, convert_dtype raises a warning.
        """
        spec_type = 'float64'
        value_types = ['double', 'float64']
        self._test_convert_alias(spec_type, value_types)

        spec_type = 'float64'
        value_types = ['float', 'float32', 'long', 'int64', 'int', 'int32', 'int16', 'short', 'int8', 'uint64', 'uint',
                       'uint32', 'uint16', 'uint8', 'bool']
        self._test_convert_higher_precision_helper(spec_type, value_types)

        spec_type = 'int64'
        value_types = ['long', 'int64']
        self._test_convert_alias(spec_type, value_types)

        spec_type = 'int64'
        value_types = ['double', 'float64', 'float', 'float32', 'int', 'int32', 'int16', 'short', 'int8', 'uint64',
                       'uint', 'uint32', 'uint16', 'uint8', 'bool']
        self._test_convert_higher_precision_helper(spec_type, value_types)

        spec_type = 'uint64'
        value_types = ['uint64']
        self._test_convert_alias(spec_type, value_types)

        spec_type = 'uint64'
        value_types = ['double', 'float64', 'float', 'float32', 'long', 'int64', 'int', 'int32', 'int16', 'short',
                       'int8', 'uint', 'uint32', 'uint16', 'uint8', 'bool']
        self._test_convert_higher_precision_helper(spec_type, value_types)

    def test_convert_to_float32_spec(self):
        """Test conversion of various types to float32.
        If given a value with precision > float32 and float base type, convert_dtype will keep the higher precision.
        If given a value with 64-bit precision and different base type, convert_dtype will convert to float64.
        If given a value that is float32, convert_dtype will convert to float32.
        If given a value with precision <= float32, convert_dtype will convert to float32 and raise a warning.
        """
        spec_type = 'float32'
        value_types = ['double', 'float64']
        self._test_keep_higher_precision_helper(spec_type, value_types)

        value_types = ['long', 'int64', 'uint64']
        expected_type = 'float64'
        self._test_change_basetype_helper(spec_type, value_types, expected_type)

        value_types = ['float', 'float32']
        self._test_convert_alias(spec_type, value_types)

        value_types = ['int', 'int32', 'int16', 'short', 'int8', 'uint', 'uint32', 'uint16', 'uint8', 'bool']
        self._test_convert_higher_precision_helper(spec_type, value_types)

    def test_convert_to_int32_spec(self):
        """Test conversion of various types to int32.
        If given a value with precision > int32 and int base type, convert_dtype will keep the higher precision.
        If given a value with 64-bit precision and different base type, convert_dtype will convert to int64.
        If given a value that is int32, convert_dtype will convert to int32.
        If given a value with precision <= int32, convert_dtype will convert to int32 and raise a warning.
        """
        spec_type = 'int32'
        value_types = ['int64', 'long']
        self._test_keep_higher_precision_helper(spec_type, value_types)

        value_types = ['double', 'float64', 'uint64']
        expected_type = 'int64'
        self._test_change_basetype_helper(spec_type, value_types, expected_type)

        value_types = ['int', 'int32']
        self._test_convert_alias(spec_type, value_types)

        value_types = ['float', 'float32', 'int16', 'short', 'int8', 'uint', 'uint32', 'uint16', 'uint8', 'bool']
        self._test_convert_higher_precision_helper(spec_type, value_types)

    def test_convert_to_uint32_spec(self):
        """Test conversion of various types to uint32.
        If given a value with precision > uint32 and uint base type, convert_dtype will keep the higher precision.
        If given a value with 64-bit precision and different base type, convert_dtype will convert to uint64.
        If given a value that is uint32, convert_dtype will convert to uint32.
        If given a value with precision <= uint32, convert_dtype will convert to uint32 and raise a warning.
        """
        spec_type = 'uint32'
        value_types = ['uint64']
        self._test_keep_higher_precision_helper(spec_type, value_types)

        value_types = ['double', 'float64', 'long', 'int64']
        expected_type = 'uint64'
        self._test_change_basetype_helper(spec_type, value_types, expected_type)

        value_types = ['uint', 'uint32']
        self._test_convert_alias(spec_type, value_types)

        value_types = ['float', 'float32', 'int', 'int32', 'int16', 'short', 'int8', 'uint16', 'uint8', 'bool']
        self._test_convert_higher_precision_helper(spec_type, value_types)

    def test_convert_to_int16_spec(self):
        """Test conversion of various types to int16.
        If given a value with precision > int16 and int base type, convert_dtype will keep the higher precision.
        If given a value with 64-bit precision and different base type, convert_dtype will convert to int64.
        If given a value with 32-bit precision and different base type, convert_dtype will convert to int32.
        If given a value that is int16, convert_dtype will convert to int16.
        If given a value with precision <= int16, convert_dtype will convert to int16 and raise a warning.
        """
        spec_type = 'int16'
        value_types = ['long', 'int64', 'int', 'int32']
        self._test_keep_higher_precision_helper(spec_type, value_types)

        value_types = ['double', 'float64', 'uint64']
        expected_type = 'int64'
        self._test_change_basetype_helper(spec_type, value_types, expected_type)

        value_types = ['float', 'float32', 'uint', 'uint32']
        expected_type = 'int32'
        self._test_change_basetype_helper(spec_type, value_types, expected_type)

        value_types = ['int16', 'short']
        self._test_convert_alias(spec_type, value_types)

        value_types = ['int8', 'uint16', 'uint8', 'bool']
        self._test_convert_higher_precision_helper(spec_type, value_types)

    def test_convert_to_uint16_spec(self):
        """Test conversion of various types to uint16.
        If given a value with precision > uint16 and uint base type, convert_dtype will keep the higher precision.
        If given a value with 64-bit precision and different base type, convert_dtype will convert to uint64.
        If given a value with 32-bit precision and different base type, convert_dtype will convert to uint32.
        If given a value that is uint16, convert_dtype will convert to uint16.
        If given a value with precision <= uint16, convert_dtype will convert to uint16 and raise a warning.
        """
        spec_type = 'uint16'
        value_types = ['uint64', 'uint', 'uint32']
        self._test_keep_higher_precision_helper(spec_type, value_types)

        value_types = ['double', 'float64', 'long', 'int64']
        expected_type = 'uint64'
        self._test_change_basetype_helper(spec_type, value_types, expected_type)

        value_types = ['float', 'float32', 'int', 'int32']
        expected_type = 'uint32'
        self._test_change_basetype_helper(spec_type, value_types, expected_type)

        value_types = ['uint16']
        self._test_convert_alias(spec_type, value_types)

        value_types = ['int16', 'short', 'int8', 'uint8', 'bool']
        self._test_convert_higher_precision_helper(spec_type, value_types)

    def test_convert_to_bool_spec(self):
        """Test conversion of various types to bool.
        If given a value with type bool, convert_dtype will convert to bool.
        If given a value with type int8/uint8, convert_dtype will convert to bool and raise a warning.
        Otherwise, convert_dtype will raise an error.
        """
        spec_type = 'bool'
        value_types = ['bool']
        self._test_convert_alias(spec_type, value_types)

        value_types = ['uint8', 'int8']
        self._test_convert_higher_precision_helper(spec_type, value_types)

        value_types = ['double', 'float64', 'float', 'float32', 'long', 'int64', 'int', 'int32', 'int16', 'short',
                       'uint64', 'uint', 'uint32', 'uint16']
        self._test_convert_mismatch_helper(spec_type, value_types)

    def _get_type(self, type_str):
        return ObjectMapper._ObjectMapper__dtypes[type_str]  # apply ObjectMapper mapping string to dtype

    def _test_convert_alias(self, spec_type, value_types):
        data = 1
        spec = DatasetSpec('an example dataset', spec_type, name='data')
        match = (self._get_type(spec_type)(data), self._get_type(spec_type))
        for dtype in value_types:
            value = self._get_type(dtype)(data)  # convert data to given dtype
            with self.subTest(dtype=dtype):
                ret = ObjectMapper.convert_dtype(spec, value)
                self.assertTupleEqual(ret, match)
                self.assertIs(ret[0].dtype.type, match[1])

    def _test_convert_higher_precision_helper(self, spec_type, value_types):
        data = 1
        spec = DatasetSpec('an example dataset', spec_type, name='data')
        match = (self._get_type(spec_type)(data), self._get_type(spec_type))
        for dtype in value_types:
            value = self._get_type(dtype)(data)  # convert data to given dtype
            with self.subTest(dtype=dtype):
                s = np.dtype(self._get_type(spec_type))
                g = np.dtype(self._get_type(dtype))
                msg = ("Spec 'data': Value with data type %s is being converted to data type %s as specified."
                       % (g.name, s.name))
                with self.assertWarnsWith(UserWarning, msg):
                    ret = ObjectMapper.convert_dtype(spec, value)
                self.assertTupleEqual(ret, match)
                self.assertIs(ret[0].dtype.type, match[1])

    def _test_keep_higher_precision_helper(self, spec_type, value_types):
        data = 1
        spec = DatasetSpec('an example dataset', spec_type, name='data')
        for dtype in value_types:
            value = self._get_type(dtype)(data)
            match = (value, self._get_type(dtype))
            with self.subTest(dtype=dtype):
                ret = ObjectMapper.convert_dtype(spec, value)
                self.assertTupleEqual(ret, match)
                self.assertIs(ret[0].dtype.type, match[1])

    def _test_change_basetype_helper(self, spec_type, value_types, exp_type):
        data = 1
        spec = DatasetSpec('an example dataset', spec_type, name='data')
        match = (self._get_type(exp_type)(data), self._get_type(exp_type))
        for dtype in value_types:
            value = self._get_type(dtype)(data)  # convert data to given dtype
            with self.subTest(dtype=dtype):
                s = np.dtype(self._get_type(spec_type))
                e = np.dtype(self._get_type(exp_type))
                g = np.dtype(self._get_type(dtype))
                msg = ("Spec 'data': Value with data type %s is being converted to data type %s "
                       "(min specification: %s)." % (g.name, e.name, s.name))
                with self.assertWarnsWith(UserWarning, msg):
                    ret = ObjectMapper.convert_dtype(spec, value)
                self.assertTupleEqual(ret, match)
                self.assertIs(ret[0].dtype.type, match[1])

    def _test_convert_mismatch_helper(self, spec_type, value_types):
        data = 1
        spec = DatasetSpec('an example dataset', spec_type, name='data')
        for dtype in value_types:
            value = self._get_type(dtype)(data)  # convert data to given dtype
            with self.subTest(dtype=dtype):
                s = np.dtype(self._get_type(spec_type))
                g = np.dtype(self._get_type(dtype))
                msg = "expected %s, received %s - must supply %s" % (s.name, g.name, s.name)
                with self.assertRaisesWith(ValueError, msg):
                    ObjectMapper.convert_dtype(spec, value)

    def test_dci_input(self):
        spec = DatasetSpec('an example dataset', 'int64', name='data')
        value = DataChunkIterator(np.array([1, 2, 3], dtype=np.int32))
        msg = "Spec 'data': Value with data type int32 is being converted to data type int64 as specified."
        with self.assertWarnsWith(UserWarning, msg):
            ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)  # no conversion
        self.assertIs(ret, value)
        self.assertEqual(ret_dtype, np.int64)

        spec = DatasetSpec('an example dataset', 'int16', name='data')
        value = DataChunkIterator(np.array([1, 2, 3], dtype=np.int32))
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)  # no conversion
        self.assertIs(ret, value)
        self.assertEqual(ret_dtype, np.int32)  # increase precision

    def test_text_spec(self):
        text_spec_types = ['text', 'utf', 'utf8', 'utf-8']
        for spec_type in text_spec_types:
            with self.subTest(spec_type=spec_type):
                spec = DatasetSpec('an example dataset', spec_type, name='data')

                value = 'a'
                ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
                self.assertEqual(ret, value)
                self.assertIs(type(ret), str)
                self.assertEqual(ret_dtype, 'utf8')

                value = b'a'
                ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
                self.assertEqual(ret, 'a')
                self.assertIs(type(ret), str)
                self.assertEqual(ret_dtype, 'utf8')

                value = ['a', 'b']
                ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
                self.assertListEqual(ret, value)
                self.assertIs(type(ret[0]), str)
                self.assertEqual(ret_dtype, 'utf8')

                value = np.array(['a', 'b'])
                ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
                np.testing.assert_array_equal(ret, value)
                self.assertEqual(ret_dtype, 'utf8')

                value = np.array(['a', 'b'], dtype='S1')
                ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
                np.testing.assert_array_equal(ret, np.array(['a', 'b'], dtype='U1'))
                self.assertEqual(ret_dtype, 'utf8')

                value = []
                ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
                self.assertListEqual(ret, value)
                self.assertEqual(ret_dtype, 'utf8')

                value = 1
                msg = "Expected unicode or ascii string, got <class 'int'>"
                with self.assertRaisesWith(ValueError, msg):
                    ObjectMapper.convert_dtype(spec, value)

                value = DataChunkIterator(np.array(['a', 'b']))
                ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)  # no conversion
                self.assertIs(ret, value)
                self.assertEqual(ret_dtype, 'utf8')

                value = DataChunkIterator(np.array(['a', 'b'], dtype='S1'))
                ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)  # no conversion
                self.assertIs(ret, value)
                self.assertEqual(ret_dtype, 'utf8')

    @unittest.skipIf(not H5PY_3, "Use StrDataset only for h5py 3+")
    def test_text_spec_str_dataset(self):
        text_spec_types = ['text', 'utf', 'utf8', 'utf-8']
        for spec_type in text_spec_types:
            with self.subTest(spec_type=spec_type):
                with h5py.File("test.h5", "w", driver="core", backing_store=False) as f:
                    spec = DatasetSpec('an example dataset', spec_type, name='data')

                    value = StrDataset(f.create_dataset('data', data=['a', 'b', 'c']), None)
                    ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)  # no conversion
                    self.assertIs(ret, value)
                    self.assertEqual(ret_dtype, 'utf8')

    @unittest.skipIf(not NUMPY_2, "StringDType requires numpy 2.0+")
    def test_text_spec_stringdtype(self):
        """Test that a numpy variable-length string array for a text spec passes through as utf8."""
        text_spec_types = ['text', 'utf', 'utf8', 'utf-8']
        for spec_type in text_spec_types:
            with self.subTest(spec_type=spec_type):
                spec = DatasetSpec('an example dataset', spec_type, name='data')

                value = np.array(['a', 'bb'], dtype=np.dtypes.StringDType())
                ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)  # no conversion
                self.assertIs(ret, value)
                self.assertEqual(ret_dtype, 'utf8')

    def test_ascii_spec(self):
        ascii_spec_types = ['ascii', 'bytes']
        for spec_type in ascii_spec_types:
            with self.subTest(spec_type=spec_type):
                spec = DatasetSpec('an example dataset', spec_type, name='data')

                value = 'a'
                ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
                self.assertEqual(ret, b'a')
                self.assertIs(type(ret), bytes)
                self.assertEqual(ret_dtype, 'ascii')

                value = b'a'
                ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
                self.assertEqual(ret, b'a')
                self.assertIs(type(ret), bytes)
                self.assertEqual(ret_dtype, 'ascii')

                value = ['a', 'b']
                ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
                self.assertListEqual(ret, [b'a', b'b'])
                self.assertIs(type(ret[0]), bytes)
                self.assertEqual(ret_dtype, 'ascii')

                value = np.array(['a', 'b'])
                ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
                np.testing.assert_array_equal(ret, np.array(['a', 'b'], dtype='S1'))
                self.assertEqual(ret_dtype, 'ascii')

                value = np.array(['a', 'b'], dtype='S1')
                ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
                np.testing.assert_array_equal(ret, value)
                self.assertEqual(ret_dtype, 'ascii')

                value = []
                ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
                self.assertListEqual(ret, value)
                self.assertEqual(ret_dtype, 'ascii')

                value = 1
                msg = "Expected unicode or ascii string, got <class 'int'>"
                with self.assertRaisesWith(ValueError, msg):
                    ObjectMapper.convert_dtype(spec, value)

                value = DataChunkIterator(np.array(['a', 'b']))
                ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)  # no conversion
                self.assertIs(ret, value)
                self.assertEqual(ret_dtype, 'ascii')

                value = DataChunkIterator(np.array(['a', 'b'], dtype='S1'))
                ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)  # no conversion
                self.assertIs(ret, value)
                self.assertEqual(ret_dtype, 'ascii')

    @unittest.skipIf(not NUMPY_2, "StringDType requires numpy 2.0+")
    def test_ascii_spec_stringdtype(self):
        """Test that a numpy variable-length string array for an ascii spec is encoded to bytes."""
        ascii_spec_types = ['ascii', 'bytes']
        for spec_type in ascii_spec_types:
            with self.subTest(spec_type=spec_type):
                spec = DatasetSpec('an example dataset', spec_type, name='data')

                value = np.array(['a', 'b'], dtype=np.dtypes.StringDType())
                ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
                np.testing.assert_array_equal(ret, np.array(['a', 'b'], dtype='S1'))
                self.assertEqual(ret_dtype, 'ascii')

                value = np.array(['caf\u00e9'], dtype=np.dtypes.StringDType())
                with self.assertRaises(UnicodeEncodeError):
                    ObjectMapper.convert_dtype(spec, value)

    def test_no_spec(self):
        spec_type = None
        spec = DatasetSpec('an example dataset', spec_type, name='data')

        value = [1, 2, 3]
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertListEqual(ret, value)
        self.assertIs(type(ret[0]), int)
        self.assertEqual(ret_dtype, int)

        value = np.uint64(4)
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(ret, value)
        self.assertIs(type(ret), np.uint64)
        self.assertEqual(ret_dtype, np.uint64)

        value = 'hello'
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(ret, value)
        self.assertIs(type(ret), str)
        self.assertEqual(ret_dtype, 'utf8')

        value = b'hello'
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(ret, value)
        self.assertIs(type(ret), bytes)
        self.assertEqual(ret_dtype, 'ascii')

        value = np.array(['aa', 'bb'])
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        np.testing.assert_array_equal(ret, value)
        self.assertEqual(ret_dtype, 'utf8')

        value = np.array(['aa', 'bb'], dtype='S2')
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        np.testing.assert_array_equal(ret, value)
        self.assertEqual(ret_dtype, 'ascii')

        value = DataChunkIterator(data=[1, 2, 3])
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(ret, value)
        self.assertIs(ret.dtype.type, np.dtype(int).type)
        self.assertIs(type(ret.data[0]), int)
        self.assertEqual(ret_dtype, np.dtype(int).type)

        value = DataChunkIterator(data=['a', 'b'])
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(ret, value)
        self.assertIs(ret.dtype.type, np.str_)
        self.assertIs(type(ret.data[0]), str)
        self.assertEqual(ret_dtype, 'utf8')

        value = H5DataIO(np.arange(30).reshape(5, 2, 3))
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(ret, value)
        self.assertIs(ret.data.dtype.type, np.dtype(int).type)
        self.assertEqual(ret_dtype, np.dtype(int).type)

        value = H5DataIO(['foo', 'bar'])
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(ret, value)
        self.assertIs(type(ret.data[0]), str)
        self.assertEqual(ret_dtype, 'utf8')

        value = H5DataIO([b'foo', b'bar'])
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(ret, value)
        self.assertIs(type(ret.data[0]), bytes)
        self.assertEqual(ret_dtype, 'ascii')

        value = []
        msg = "Cannot infer dtype of empty list or tuple. Please use numpy array with specified dtype."
        with self.assertRaisesWith(ValueError, msg):
            ObjectMapper.convert_dtype(spec, value)

    @unittest.skipIf(not NUMPY_2, "StringDType requires numpy 2.0+")
    def test_no_spec_stringdtype(self):
        """Test that the dtype of a numpy variable-length string array is inferred as utf8."""
        spec = DatasetSpec('an example dataset', None, name='data')

        value = np.array(['aa', 'bb'], dtype=np.dtypes.StringDType())
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertIs(ret, value)
        self.assertEqual(ret_dtype, 'utf8')

    def test_infer_mixed_numeric_sequence(self):
        for dtype in (None, 'numeric'):
            spec = DatasetSpec('an example dataset', dtype, name='data')
            for data, expected in (
                ([1, 2.7], np.float64),
                ((np.uint8(1), np.uint16(770)), np.uint16),
                ([np.array([1], dtype='u1'), np.array([410], dtype='u2')], np.uint16),
                ([np.ma.array([1], dtype='u1'), np.ma.array([410], dtype='u2')], np.uint16),
                ([[1, 2], [2.5, 3.5]], np.float64),
                ([np.uint64(2**63 + 3), np.int64(1)], np.uint64),
                ([np.uint64(2**63 - 1), np.int64(-1)], np.int64),
                ([np.array([2**60]), np.array([1.5])], np.float64),
            ):
                for values in (data, data[::-1]):
                    with self.subTest(dtype=dtype, values=values):
                        result, inferred = ObjectMapper.convert_dtype(spec, values)
                        self.assertIs(result, values)
                        self.assertIs(inferred, expected)

    def test_reject_incompatible_sequences(self):
        spec = DatasetSpec('an example dataset', None, name='data')
        for data, expected in (([True, 1.5], 'bool, float'),
                               ([True, "yes", False, "no"], 'bool, str'),
                               ([True, np.nan, False], 'bool, float'),
                               ([1.0, 2**53 + 1, None], 'NoneType, float, int'),
                               ([1, "two"], 'int, str')):
            for values in (data, data[::-1]):
                with self.subTest(values=values):
                    with self.assertRaisesRegex(ValueError, expected):
                        ObjectMapper.convert_dtype(spec, values)

    def test_infer_numeric_sequence_precision(self):
        spec = DatasetSpec('an example dataset', None, name='data')
        for values in ([2**53 + 1, 1.5],
                       [np.array([2**63 - 1]), np.array([1.5])],
                       [np.array([2**64 - 1], dtype='u8'), np.array([1.5])],
                       [np.uint64(2**63), -1]):
            with self.subTest(values=values):
                with self.assertRaisesRegex(ValueError, "Cannot represent"):
                    ObjectMapper.convert_dtype(spec, values)

    def test_infer_array_sequence_from_metadata(self):
        spec = DatasetSpec('an example dataset', None, name='data')
        with h5py.File('sequences.h5', 'w', driver='core', backing_store=False) as f:
            small = f.create_dataset('small', shape=(2,), dtype='u1')
            wide = f.create_dataset('wide', shape=(2,), dtype='u2')
            self.assertIs(ObjectMapper.convert_dtype(spec, [small, wide])[1], np.uint16)
            ids = f.create_dataset('ids', shape=(2,), dtype='u8')
            real = f.create_dataset('real', shape=(2,), dtype='f8')
            with self.assertRaisesRegex(ValueError, "Cannot verify"):
                ObjectMapper.convert_dtype(spec, [ids, real])

    def test_numeric_spec(self):
        spec_type = 'numeric'
        spec = DatasetSpec('an example dataset', spec_type, name='data')

        value = np.uint64(4)
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(ret, value)
        self.assertIs(type(ret), np.uint64)
        self.assertEqual(ret_dtype, np.uint64)

        value = DataChunkIterator(data=[1, 2, 3])
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(ret, value)
        self.assertIs(ret.dtype.type, np.dtype(int).type)
        self.assertIs(type(ret.data[0]), int)
        self.assertEqual(ret_dtype, np.dtype(int).type)

        value = ['a', 'b']
        msg = "Cannot convert from <class 'str'> to 'numeric' specification dtype."
        with self.assertRaisesWith(ValueError, msg):
            ObjectMapper.convert_dtype(spec, value)

        value = np.array(['a', 'b'])
        msg = "Cannot convert from <class 'numpy.str_'> to 'numeric' specification dtype."
        with self.assertRaisesWith(ValueError, msg):
            ObjectMapper.convert_dtype(spec, value)

        value = []
        msg = "Cannot infer dtype of empty list or tuple. Please use numpy array with specified dtype."
        with self.assertRaisesWith(ValueError, msg):
            ObjectMapper.convert_dtype(spec, value)

    def test_bool_spec(self):
        spec_type = 'bool'
        spec = DatasetSpec('an example dataset', spec_type, name='data')

        value = np.bool_(True)
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(ret, value)
        self.assertIs(type(ret), np.bool_)
        self.assertEqual(ret_dtype, np.bool_)

        value = True
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(ret, value)
        self.assertIs(type(ret), np.bool_)
        self.assertEqual(ret_dtype, np.bool_)

    def test_compound_type(self):
        """Test that convert_dtype passes through arguments if spec dtype is a list without any validation."""
        spec_type = [DtypeSpec('an int field', 'f1', 'int'), DtypeSpec('a float field', 'f2', 'float')]
        spec = DatasetSpec('an example dataset', spec_type, name='data')
        value = ['a', 1, 2.2]
        res, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertListEqual(res, value)
        self.assertListEqual(ret_dtype, spec_type)

    def test_isodatetime_spec(self):
        spec_type = 'isodatetime'
        spec = DatasetSpec('an example dataset', spec_type, name='data')

        # NOTE: datetime.isoformat is called on all values with a datetime spec before conversion
        # see ObjectMapper.get_attr_value
        value = datetime(2020, 11, 10).isoformat()
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(ret, b'2020-11-10T00:00:00')
        self.assertIs(type(ret), bytes)
        self.assertEqual(ret_dtype, 'ascii')

    def test_isodate_spec(self):
        spec_type = 'isodatetime'
        spec = DatasetSpec('an example dataset', spec_type, name='data')

        # NOTE: datetime.isoformat is called on all values with a datetime spec before conversion
        # see ObjectMapper.get_attr_value
        value = date(2020, 11, 10).isoformat()
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(ret, b'2020-11-10')
        self.assertIs(type(ret), bytes)
        self.assertEqual(ret_dtype, 'ascii')

    def test_isodatetime_spec_datetime_value(self):
        """Raw datetime/date values must convert directly (typed-dataset path skips __convert_string)."""
        spec = DatasetSpec(doc='an example dataset', dtype='isodatetime', name='data')

        ret, ret_dtype = ObjectMapper.convert_dtype(spec, datetime(2020, 11, 10))
        self.assertEqual(ret, b'2020-11-10T00:00:00')
        self.assertEqual(ret_dtype, 'ascii')

        ret, ret_dtype = ObjectMapper.convert_dtype(spec, date(2020, 11, 10))
        self.assertEqual(ret, b'2020-11-10')
        self.assertEqual(ret_dtype, 'ascii')

    def test_isodatetime_spec_bytes_value(self):
        """Bytes input passes through _isoformat unchanged."""
        spec = DatasetSpec(doc='an example dataset', dtype='isodatetime', name='data')
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, b'2020-11-10T00:00:00')
        self.assertEqual(ret, b'2020-11-10T00:00:00')
        self.assertEqual(ret_dtype, 'ascii')

    def test_isodatetime_spec_invalid_type(self):
        """Non-datetime/str/bytes input to _isoformat raises ValueError."""
        spec = DatasetSpec(doc='an example dataset', dtype='isodatetime', name='data')
        with self.assertRaisesRegex(ValueError, "Expected datetime, date, str, or bytes"):
            ObjectMapper.convert_dtype(spec, 12345)

    def test_isodatetime_spec_empty_list(self):
        """Empty list/tuple branch returns 'ascii' for isodatetime spec."""
        spec = DatasetSpec(doc='an example dataset', dtype='isodatetime', name='data', dims=(None,))
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, [])
        self.assertEqual(ret, [])
        self.assertEqual(ret_dtype, 'ascii')

    def test_isodatetime_spec_ndarray_object(self):
        """ndarray(dtype=object) of datetimes goes through the elementwise _isoformat branch."""
        spec = DatasetSpec(doc='an example dataset', dtype='isodatetime', name='data', dims=(None,))
        value = np.array([datetime(2020, 11, 10), datetime(2020, 11, 11)], dtype=object)
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(list(ret), [b'2020-11-10T00:00:00', b'2020-11-11T00:00:00'])
        self.assertEqual(ret_dtype, 'ascii')

    def test_get_attr_value_isodatetime_spec_ndarray_object(self):
        """0-d ndarray elements from an object array should be converted as scalars."""
        spec = DatasetSpec(doc='an example dataset', dtype='isodatetime', name='data', dims=(None,))
        mapper = ObjectMapper(spec)
        value = np.array([
            np.array('2020-11-10T00:00:00', dtype=object),
            np.array('2020-11-11T00:00:00', dtype=object),
        ], dtype=object)
        mapper.map_spec('data', spec)

        ret = mapper.get_attr_value(spec=spec, container=DataContainer(value), manager=BuildManager(TypeMap()))

        self.assertEqual(ret, ['2020-11-10T00:00:00', '2020-11-11T00:00:00'])

    def test_get_attr_value_isodatetime_spec_0d_ndarray_object(self):
        """A top-level 0-d ndarray should be converted to a scalar string."""
        spec = DatasetSpec(doc='an example dataset', dtype='isodatetime', name='data', dims=(None,))
        mapper = ObjectMapper(spec)
        mapper.map_spec('data', spec)
        value = np.array('2020-11-10T00:00:00', dtype=object)

        ret = mapper.get_attr_value(spec=spec, container=DataContainer(value), manager=BuildManager(TypeMap()))

        self.assertEqual(ret, '2020-11-10T00:00:00')

    def test_isodatetime_spec_ndarray_string(self):
        """ndarray of pre-formatted ISO strings takes the non-object astype('S') branch."""
        spec = DatasetSpec(doc='an example dataset', dtype='isodatetime', name='data', dims=(None,))
        value = np.array(['2020-11-10T00:00:00', '2020-11-11T00:00:00'])
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(list(ret), [b'2020-11-10T00:00:00', b'2020-11-11T00:00:00'])
        self.assertEqual(ret_dtype, 'ascii')

    @unittest.skipIf(not NUMPY_2, "StringDType requires numpy 2.0+")
    def test_isodatetime_spec_ndarray_stringdtype(self):
        """ndarray of ISO strings with StringDType takes the np.char.encode branch."""
        spec = DatasetSpec(doc='an example dataset', dtype='isodatetime', name='data', dims=(None,))
        value = np.array(['2020-11-10T00:00:00', '2020-11-11T00:00:00'], dtype=np.dtypes.StringDType())
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(list(ret), [b'2020-11-10T00:00:00', b'2020-11-11T00:00:00'])
        self.assertEqual(ret_dtype, 'ascii')

    def test_isodatetime_spec_data_chunk_iterator(self):
        """DataChunkIterator with isodatetime spec returns 'ascii' ret_dtype."""
        spec = DatasetSpec(doc='an example dataset', dtype='isodatetime', name='data', dims=(None,))
        value = DataChunkIterator(data=[datetime(2020, 11, 10), datetime(2020, 11, 11)])
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertIs(ret, value)
        self.assertEqual(ret_dtype, 'ascii')

    @unittest.skipIf(not ZARR_INSTALLED, "Zarr is not installed")
    def test_isodatetime_spec_zarr_array(self):
        """Zarr arrays with isodatetime spec pass through with 'ascii' ret_dtype."""
        import zarr
        spec = DatasetSpec(doc='an example dataset', dtype='isodatetime', name='data', dims=(None,))
        value = zarr.array(['2020-11-10T00:00:00', '2020-11-11T00:00:00'])
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertIs(type(ret), zarr.Array)
        self.assertEqual(ret_dtype, 'ascii')

    @unittest.skipIf(not ZARR_INSTALLED, "Zarr is not installed")
    def test_get_attr_value_isodatetime_spec_zarr_array(self):
        """0-d arrays from zarr scalar indexing should be converted as scalars."""
        import zarr
        spec = DatasetSpec(doc='an example dataset', dtype='isodatetime', name='data', dims=(None,))
        mapper = ObjectMapper(spec)
        mapper.map_spec('data', spec)
        value = zarr.array(['2020-11-10T00:00:00', '2020-11-11T00:00:00'])

        ret = mapper.get_attr_value(spec=spec, container=DataContainer(value), manager=BuildManager(TypeMap()))

        self.assertEqual(ret, ['2020-11-10T00:00:00', '2020-11-11T00:00:00'])

    @unittest.skipIf(not ZARR_INSTALLED, "Zarr is not installed")
    def test_get_attr_value_isodatetime_spec_0d_zarr_array(self):
        """A top-level 0-d zarr array should be converted to a scalar string."""
        import zarr
        spec = DatasetSpec(doc='an example dataset', dtype='isodatetime', name='data', dims=(None,))
        mapper = ObjectMapper(spec)
        mapper.map_spec('data', spec)
        value = zarr.array('2020-11-10T00:00:00')

        ret = mapper.get_attr_value(spec=spec, container=DataContainer(value), manager=BuildManager(TypeMap()))

        self.assertEqual(ret, '2020-11-10T00:00:00')

    def test_get_attr_value_text_spec_0d_ndarray_object(self):
        """A top-level 0-d ndarray for a text spec is converted to a scalar string."""
        spec = DatasetSpec(doc='an example dataset', dtype='text', name='data', dims=(None,))
        mapper = ObjectMapper(spec)
        mapper.map_spec('data', spec)
        value = np.array('Alice', dtype=object)

        ret = mapper.get_attr_value(spec=spec, container=DataContainer(value), manager=BuildManager(TypeMap()))

        self.assertEqual(ret, 'Alice')

    @unittest.skipIf(not ZARR_INSTALLED, "Zarr is not installed")
    def test_get_attr_value_text_spec_zarr_array(self):
        """A zarr array for a text spec is converted elementwise to strings."""
        import zarr
        spec = DatasetSpec(doc='an example dataset', dtype='text', name='data', dims=(None,))
        mapper = ObjectMapper(spec)
        mapper.map_spec('data', spec)
        value = zarr.array(['Alice', 'Bob'])

        ret = mapper.get_attr_value(spec=spec, container=DataContainer(value), manager=BuildManager(TypeMap()))

        self.assertEqual(ret, ['Alice', 'Bob'])

    @unittest.skipIf(not ZARR_INSTALLED, "Zarr is not installed")
    def test_zarr_array_spec_vlen_utf8(self):
        """Test that converting a zarr array with utf8 dtype for a variable length utf8 dtype spec
        returns the same object with a utf8 ret_dtype."""
        import zarr
        from zarr.dtype import VariableLengthUTF8

        spec = DatasetSpec('an example dataset', 'text', name='data')

        value = zarr.array(['a', 'b'])  # fixed length unicode (dtype = <U1)
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(ret, value)
        self.assertIs(type(ret), zarr.Array)
        self.assertIs(ret.dtype.type, np.str_)
        self.assertEqual(ret_dtype, 'utf8')

        value = zarr.array(['a', 'b'], dtype=VariableLengthUTF8())  # variable length unicode
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(ret, value)
        self.assertIs(type(ret), zarr.Array)
        self.assertEqual(ret.dtype.kind, 'T')  # zarr v3 reads variable length strings as numpy's StringDType
        self.assertEqual(ret_dtype, 'utf8')

    @unittest.skipIf(not ZARR_INSTALLED, "Zarr is not installed")
    def test_zarr_array_spec_vlen_ascii(self):
        """Test that converting a zarr array with fixed length utf8 dtype for a variable length ascii dtype spec
        returns the same object with a ascii ret_dtype."""
        import zarr
        from zarr.dtype import VariableLengthUTF8

        spec = DatasetSpec('an example dataset', 'ascii', name='data')

        value = zarr.array(['a', 'b'])  # fixed length unicode (dtype = <U1)
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(ret, value)
        self.assertIs(type(ret), zarr.Array)
        self.assertIs(ret.dtype.type, np.str_)  # the zarr array is not converted
        self.assertEqual(ret_dtype, 'ascii')  # the dtype of the builder will be ascii

        value = zarr.array(['a', 'b'], dtype=VariableLengthUTF8())  # variable length unicode
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, value)
        self.assertEqual(ret, value)
        self.assertIs(type(ret), zarr.Array)
        self.assertEqual(ret.dtype.kind, 'T')  # the zarr array is not converted
        self.assertEqual(ret_dtype, 'ascii')  # the dtype of the builder will be ascii

    def test_complex_number_rejection(self):
        """Test that complex numbers are properly rejected."""
        spec = DatasetSpec('an example dataset', 'float64', name='data')

        # Test single complex number
        with self.assertRaisesWith(ValueError, "Complex numbers are not supported"):
            ObjectMapper.convert_dtype(spec, 1 + 2j)

        # Test complex numpy array
        with self.assertRaisesWith(ValueError, "Complex numbers are not supported"):
            ObjectMapper.convert_dtype(spec, np.array([1 + 2j, 3 + 4j]))

        # Test list containing complex numbers
        with self.assertRaisesWith(ValueError, "Complex numbers are not supported"):
            ObjectMapper.convert_dtype(spec, [1.0, 2 + 3j, 4.0])

        # Test that real numbers still work
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, np.array([1.0, 2.0, 3.0]))
        self.assertIsInstance(ret, np.ndarray)
        self.assertEqual(ret_dtype, np.float64)

        # Test that regular Python float still works
        ret, ret_dtype = ObjectMapper.convert_dtype(spec, 3.14)
        self.assertIsInstance(ret, np.float64)
        self.assertEqual(ret_dtype, np.float64)
