from hdmf.data_utils import append_data, extend_data
from hdmf.testing import TestCase

import h5py
import numpy as np
from numpy.testing import assert_array_equal

try:
    import zarr
    ZARR_INSTALLED = True
except ImportError:
    ZARR_INSTALLED = False


class MyIterable:
    def __init__(self, data):
        self.data = data


class TestAppendData(TestCase):
    def test_append_exception(self):
        data = MyIterable([1, 2, 3, 4, 5])
        with self.assertRaises(ValueError):
            append_data(data, 4)

    def test_append_1D_to_2D(self):
        data = np.array([[1, 2], [3, 4]])
        arg = np.array([5, 6])
        new = append_data(data, arg)
        assert_array_equal(new, np.array([[1, 2],
                                       [3, 4],
                                       [5, 6]]))

    def test_append_same_dim_array_arg(self):
        data = np.array([[1, 2], [3, 4]])
        arg = np.array([[5, 6]])
        new = append_data(data, arg)
        assert_array_equal(new, np.array([[1, 2],
                                       [3, 4],
                                       [5, 6]]))


class TestExtendData(TestCase):
    def test_extend_exception(self):
        with self.assertRaises(ValueError):
            extend_data(MyIterable([1, 2, 3]), [4, 5])

    def test_extend_numpy(self):
        assert_array_equal(extend_data(np.array([1, 2]), [3, 4]), np.array([1, 2, 3, 4]))

    def test_extend_numpy_empty(self):
        for data in (np.array([1, 2]), np.array([[1, 2], [3, 4]])):
            with self.subTest(ndim=data.ndim):
                new = extend_data(data, [])
                assert_array_equal(new, data)
                self.assertEqual(new.dtype, data.dtype)

    def test_extend_hdf5(self):
        with h5py.File("test.h5", "w", driver="core", backing_store=False) as f:
            data = f.create_dataset("data", data=[1, 2], maxshape=(None,))
            assert_array_equal(extend_data(data, [3, 4])[:], np.array([1, 2, 3, 4]))

    def test_extend_hdf5_empty(self):
        with h5py.File("test.h5", "w", driver="core", backing_store=False) as f:
            for name, values in (("1d", [1, 2]), ("2d", [[1, 2], [3, 4]])):
                with self.subTest(name):
                    data = f.create_dataset(name, data=values, maxshape=(None,) + np.shape(values)[1:])
                    assert_array_equal(extend_data(data, [])[:], np.array(values))


class TestZarrAppendData(TestCase):
    def setUp(self):
        if not ZARR_INSTALLED:
            self.skipTest("optional Zarr package is not installed")

    def test_append_data_zarr(self):
        zarr_array = zarr.array([1,2,3])
        new = append_data(zarr_array, 4)

        assert_array_equal(new[:], np.array([1,2,3,4]))

    def test_extend_data_zarr(self):
        for values, arg in (([1, 2], [3, 4, 5]), ([[1, 2], [3, 4]], [[5, 6]])):
            with self.subTest(ndim=np.ndim(values)):
                new = extend_data(zarr.array(values), arg)
                assert_array_equal(new[:], np.array(values + arg))

    def test_extend_data_zarr_empty(self):
        for values in ([1, 2], [[1, 2], [3, 4]]):
            with self.subTest(ndim=np.ndim(values)):
                new = extend_data(zarr.array(values), [])
                assert_array_equal(new[:], np.array(values))
