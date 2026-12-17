from abc import ABCMeta, abstractmethod
from datetime import datetime, date
from unittest import mock, skip, skipIf

import h5py
import numpy as np
from dateutil.tz import tzlocal
from hdmf.build import GroupBuilder, DatasetBuilder, LinkBuilder, ReferenceBuilder, TypeMap, BuildManager
from hdmf.spec import (GroupSpec, AttributeSpec, DatasetSpec, SpecCatalog, SpecNamespace,
                       LinkSpec, RefSpec, NamespaceCatalog, DtypeSpec)
from hdmf.spec.spec import ONE_OR_MANY, ZERO_OR_MANY, ZERO_OR_ONE
from hdmf.testing import TestCase, remove_test_file
from hdmf.validate import ValidatorMap, ValidationResult, GroupValidator
from hdmf.validate.validator import get_type
from hdmf.validate.errors import (DtypeError, MissingError, ExpectedArrayError, MissingDataType,
                                  IncorrectQuantityError, IllegalLinkError, ShapeError, IncorrectDataType,
                                  ValidationWarning, Error)
from hdmf.backends.hdf5 import HDF5IO
from hdmf.utils import ZARR_INSTALLED, StrDataset

CORE_NAMESPACE = 'test_core'
# reading a dataset as a numpy variable-length string array needs numpy 2.0+ and h5py 3.14+
STRINGDTYPE_READ = (int(np.__version__.split('.')[0]) >= 2
                    and tuple(int(p) for p in h5py.__version__.split('.')[:2]) >= (3, 14))


class ValidatorTestBase(TestCase, metaclass=ABCMeta):

    def setUp(self):
        spec_catalog = SpecCatalog()
        for spec in self.getSpecs():
            spec_catalog.register_spec(spec, 'test.yaml')
        self.namespace = SpecNamespace(
            'a test namespace', CORE_NAMESPACE, [{'source': 'test.yaml'}], version='0.1.0', catalog=spec_catalog)
        self.ns_catalog = NamespaceCatalog()
        self.ns_catalog.add_namespace(self.namespace.name, self.namespace)
        self.ns_catalog.resolve_all_specs()  # some tests require spec resolution
        self.vmap = ValidatorMap(self.namespace)

    @abstractmethod
    def getSpecs(self):
        pass

    def assertValidationError(self, error, type_, name=None, reason=None):
        """Assert that a validation Error matches expectations"""
        self.assertIsInstance(error, type_)
        if name is not None:
            self.assertEqual(error.name, name)
        if reason is not None:
            self.assertEqual(error.reason, reason)


class TestEmptySpec(ValidatorTestBase):

    def getSpecs(self):
        return (GroupSpec('A test group specification with a data type', data_type_def='Bar'),)

    def test_valid(self):
        builder = GroupBuilder('my_bar', attributes={'data_type': 'Bar'})
        validator = self.vmap.get_validator('Bar')
        result = validator.validate(builder)
        self.assertEqual(len(result), 0)

    def test_invalid_missing_req_type(self):
        builder = GroupBuilder('my_bar')
        err_msg = r"builder must have data type defined with attribute '[A-Za-z_]+'"
        with self.assertRaisesRegex(ValueError, err_msg):
            self.vmap.validate(builder)


class TestBasicSpec(ValidatorTestBase):

    def getSpecs(self):
        ret = GroupSpec('A test group specification with a data type',
                        data_type_def='Bar',
                        datasets=[DatasetSpec('an example dataset', 'int', name='data',
                                              attributes=[AttributeSpec(
                                                  'attr2', 'an example integer attribute', 'int')])],
                        attributes=[AttributeSpec('attr1', 'an example string attribute', 'text')])
        return (ret,)

    def test_invalid_missing(self):
        builder = GroupBuilder('my_bar', attributes={'data_type': 'Bar'})
        validator = self.vmap.get_validator('Bar')
        result = validator.validate(builder)
        self.assertEqual(len(result), 2)
        self.assertValidationError(result[0], MissingError, name='Bar/attr1')
        self.assertValidationError(result[1], MissingError, name='Bar/data')

    def test_invalid_incorrect_type_get_validator(self):
        builder = GroupBuilder('my_bar', attributes={'data_type': 'Bar', 'attr1': 10})
        validator = self.vmap.get_validator('Bar')
        result = validator.validate(builder)
        self.assertEqual(len(result), 2)
        self.assertValidationError(result[0], DtypeError, name='Bar/attr1')
        self.assertValidationError(result[1], MissingError, name='Bar/data')

    def test_invalid_incorrect_type_validate(self):
        builder = GroupBuilder('my_bar', attributes={'data_type': 'Bar', 'attr1': 10})
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 2)
        self.assertValidationError(result[0], DtypeError, name='Bar/attr1')
        self.assertValidationError(result[1], MissingError, name='Bar/data')

    def test_valid(self):
        builder = GroupBuilder('my_bar',
                               attributes={'data_type': 'Bar', 'attr1': 'a string attribute'},
                               datasets=[DatasetBuilder('data', 100, attributes={'attr2': 10})])
        validator = self.vmap.get_validator('Bar')
        result = validator.validate(builder)
        self.assertEqual(len(result), 0)


class TestDateTimeInSpec(ValidatorTestBase):

    def getSpecs(self):
        ret = GroupSpec(
            'A test group specification with a data type',
            data_type_def='Bar',
            datasets=[
                DatasetSpec(
                    'an example dataset',
                    'int',
                    name='data',
                    attributes=[AttributeSpec('attr2', 'an example integer attribute', 'int')]
                ),
                DatasetSpec('an example time dataset', 'isodatetime', name='datetime'),
                DatasetSpec('an example time dataset', 'isodatetime', name='date', quantity='?'),
                DatasetSpec('an array of times', 'isodatetime', name='time_array', dims=('num_times',), shape=(None,)),
                DatasetSpec(
                    doc='an array with compound dtype that includes an isodatetime',
                    dtype=[
                        DtypeSpec('x', doc='x', dtype='int'),
                        DtypeSpec('y', doc='y', dtype='isodatetime'),
                    ],
                    name='cpd_array',
                    dims=('num_times',),
                    shape=(None,),
                    quantity="?",
                ),
            ],
            attributes=[AttributeSpec('attr1', 'an example string attribute', 'text')])
        return ret,

    def test_valid_isodatetime(self):
        builder = GroupBuilder(
            'my_bar',
            attributes={'data_type': 'Bar', 'attr1': 'a string attribute'},
            datasets=[
                DatasetBuilder('data', 100, attributes={'attr2': 10}),
                DatasetBuilder('datetime', datetime(2017, 5, 1, 12, 0, 0)),
                DatasetBuilder('date', date(2017, 5, 1)),
                DatasetBuilder('time_array', [datetime(2017, 5, 1, 12, 0, 0, tzinfo=tzlocal())]),
                DatasetBuilder(
                    name='cpd_array',
                    data=[(1, datetime(2017, 5, 1, 12, 0, 0, tzinfo=tzlocal()))],
                    dtype=[
                        DtypeSpec('x', doc='x', dtype='int'),
                        DtypeSpec('y', doc='y', dtype='isodatetime'),
                    ],
                ),
            ]
        )
        validator = self.vmap.get_validator('Bar')
        result = validator.validate(builder)
        self.assertEqual(len(result), 0)

    def test_invalid_isodatetime(self):
        builder = GroupBuilder(
            'my_bar',
            attributes={'data_type': 'Bar', 'attr1': 'a string attribute'},
            datasets=[
                DatasetBuilder('data', 100, attributes={'attr2': 10}),
                DatasetBuilder('datetime', 100),
                DatasetBuilder('time_array', [datetime(2017, 5, 1, 12, 0, 0, tzinfo=tzlocal())]),
            ]
        )
        validator = self.vmap.get_validator('Bar')
        result = validator.validate(builder)
        self.assertEqual(len(result), 1)
        self.assertValidationError(result[0], DtypeError, name='Bar/datetime')

    def test_invalid_isodatetime_array(self):
        builder = GroupBuilder(
            'my_bar',
            attributes={'data_type': 'Bar', 'attr1': 'a string attribute'},
            datasets=[
                DatasetBuilder('data', 100, attributes={'attr2': 10}),
                DatasetBuilder('datetime', datetime(2017, 5, 1, 12, 0, 0, tzinfo=tzlocal())),
                DatasetBuilder('time_array', datetime(2017, 5, 1, 12, 0, 0, tzinfo=tzlocal())),
            ],
        )
        validator = self.vmap.get_validator('Bar')
        result = validator.validate(builder)
        self.assertEqual(len(result), 1)
        self.assertValidationError(result[0], ExpectedArrayError, name='Bar/time_array')

    def test_invalid_cpd_isodatetime_array(self):
        builder = GroupBuilder(
            'my_bar',
            attributes={'data_type': 'Bar', 'attr1': 'a string attribute'},
            datasets=[
                DatasetBuilder('data', 100, attributes={'attr2': 10}),
                DatasetBuilder('datetime', datetime(2017, 5, 1, 12, 0, 0)),
                DatasetBuilder('date', date(2017, 5, 1)),
                DatasetBuilder('time_array', [datetime(2017, 5, 1, 12, 0, 0, tzinfo=tzlocal())]),
                DatasetBuilder(
                    name='cpd_array',
                    data=[(1, "wrong")],
                    dtype=[
                        DtypeSpec('x', doc='x', dtype='int'),
                        DtypeSpec('y', doc='y', dtype='isodatetime'),
                    ],
                ),
            ],
        )
        validator = self.vmap.get_validator('Bar')
        result = validator.validate(builder)
        self.assertEqual(len(result), 1)
        self.assertValidationError(result[0], DtypeError, name='Bar/cpd_array')


class TestNestedTypes(ValidatorTestBase):

    def getSpecs(self):
        baz = DatasetSpec('A dataset with a data type', 'int', data_type_def='Baz',
                          attributes=[AttributeSpec('attr2', 'an example integer attribute', 'int')])
        bar = GroupSpec('A test group specification with a data type',
                        data_type_def='Bar',
                        datasets=[DatasetSpec('an example dataset', data_type_inc='Baz')],
                        attributes=[AttributeSpec('attr1', 'an example string attribute', 'text')])
        foo = GroupSpec('A test group that contains a data type',
                        data_type_def='Foo',
                        groups=[GroupSpec('A Bar group for Foos', name='my_bar', data_type_inc='Bar')],
                        attributes=[AttributeSpec('foo_attr', 'a string attribute specified as text', 'text',
                                                  required=False)])

        return (bar, foo, baz)

    def test_invalid_missing_named_req_group(self):
        """Test that a MissingDataType is returned when a required named nested data type is missing."""
        foo_builder = GroupBuilder('my_foo', attributes={'data_type': 'Foo',
                                                         'foo_attr': 'example Foo object'})
        results = self.vmap.validate(foo_builder)
        self.assertEqual(len(results), 1)
        self.assertValidationError(results[0], MissingDataType, name='Foo',
                                   reason='missing data type Bar (my_bar)')

    def test_invalid_wrong_name_req_type(self):
        """Test that a MissingDataType is returned when a required nested data type is given the wrong name."""
        bar_builder = GroupBuilder('bad_bar_name',
                                   attributes={'data_type': 'Bar', 'attr1': 'a string attribute'},
                                   datasets=[DatasetBuilder('data', 100, attributes={'attr2': 10})])

        foo_builder = GroupBuilder('my_foo',
                                   attributes={'data_type': 'Foo', 'foo_attr': 'example Foo object'},
                                   groups=[bar_builder])

        results = self.vmap.validate(foo_builder)
        self.assertEqual(len(results), 1)
        self.assertValidationError(results[0], MissingDataType, name='Foo')
        self.assertEqual(results[0].data_type, 'Bar')

    def test_invalid_missing_unnamed_req_group(self):
        """Test that a MissingDataType is returned when a required unnamed nested data type is missing."""
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': 'a string attribute'})

        foo_builder = GroupBuilder('my_foo',
                                   attributes={'data_type': 'Foo', 'foo_attr': 'example Foo object'},
                                   groups=[bar_builder])

        results = self.vmap.validate(foo_builder)
        self.assertEqual(len(results), 2)
        self.assertValidationError(results[0], MissingDataType, name='Bar',
                                   reason='missing data type Baz')
        self.assertValidationError(results[1], MissingDataType, name='Foo/my_bar',
                                   reason='missing data type Baz')

    def test_valid(self):
        """Test that no errors are returned when nested data types are correctly built."""
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': 'a string attribute'},
                                   datasets=[DatasetBuilder('data', 100, attributes={'data_type': 'Baz', 'attr2': 10})])

        foo_builder = GroupBuilder('my_foo',
                                   attributes={'data_type': 'Foo', 'foo_attr': 'example Foo object'},
                                   groups=[bar_builder])

        results = self.vmap.validate(foo_builder)
        self.assertEqual(len(results), 0)

    def test_valid_wo_opt_attr(self):
        """"Test that no errors are returned when an optional attribute is omitted from a group."""
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': 'a string attribute'},
                                   datasets=[DatasetBuilder('data', 100, attributes={'data_type': 'Baz', 'attr2': 10})])
        foo_builder = GroupBuilder('my_foo',
                                   attributes={'data_type': 'Foo'},
                                   groups=[bar_builder])

        results = self.vmap.validate(foo_builder)
        self.assertEqual(len(results), 0)


class TestQuantityValidation(TestCase):

    def create_test_specs(self, q_groups, q_datasets, q_links):
        bar = GroupSpec('A test group', data_type_def='Bar')
        baz = DatasetSpec('A test dataset', 'int', data_type_def='Baz')
        qux = GroupSpec('A group to link', data_type_def='Qux')
        foo = GroupSpec('A group containing a quantity of tests and datasets',
                        data_type_def='Foo',
                        groups=[GroupSpec('A bar', data_type_inc='Bar', quantity=q_groups)],
                        datasets=[DatasetSpec('A baz', data_type_inc='Baz', quantity=q_datasets)],
                        links=[LinkSpec('A qux', target_type='Qux', quantity=q_links)],)
        return (bar, foo, baz, qux)

    def configure_specs(self, specs):
        spec_catalog = SpecCatalog()
        for spec in specs:
            spec_catalog.register_spec(spec, 'test.yaml')
        self.namespace = SpecNamespace(
            'a test namespace', CORE_NAMESPACE, [{'source': 'test.yaml'}], version='0.1.0', catalog=spec_catalog)
        self.vmap = ValidatorMap(self.namespace)

    def get_test_builder(self, n_groups, n_datasets, n_links):
        child_groups = [GroupBuilder(f'bar_{n}', attributes={'data_type': 'Bar'}) for n in range(n_groups)]
        child_datasets = [DatasetBuilder(f'baz_{n}', n, attributes={'data_type': 'Baz'}) for n in range(n_datasets)]
        child_links = [LinkBuilder(GroupBuilder(f'qux_{n}', attributes={'data_type': 'Qux'}), f'qux_{n}_link')
                       for n in range(n_links)]
        return GroupBuilder('my_foo', attributes={'data_type': 'Foo'},
                            groups=child_groups, datasets=child_datasets, links=child_links)

    def test_valid_zero_or_many(self):
        """"Verify that groups/datasets/links with ZERO_OR_MANY and a valid quantity correctly pass validation"""
        specs = self.create_test_specs(q_groups=ZERO_OR_MANY, q_datasets=ZERO_OR_MANY, q_links=ZERO_OR_MANY)
        self.configure_specs(specs)
        for n in [0, 1, 2, 5]:
            with self.subTest(quantity=n):
                builder = self.get_test_builder(n_groups=n, n_datasets=n, n_links=n)
                results = self.vmap.validate(builder)
                self.assertEqual(len(results), 0)

    def test_valid_one_or_many(self):
        """"Verify that groups/datasets/links with ONE_OR_MANY and a valid quantity correctly pass validation"""
        specs = self.create_test_specs(q_groups=ONE_OR_MANY, q_datasets=ONE_OR_MANY, q_links=ONE_OR_MANY)
        self.configure_specs(specs)
        for n in [1, 2, 5]:
            with self.subTest(quantity=n):
                builder = self.get_test_builder(n_groups=n, n_datasets=n, n_links=n)
                results = self.vmap.validate(builder)
                self.assertEqual(len(results), 0)

    def test_valid_zero_or_one(self):
        """"Verify that groups/datasets/links with ZERO_OR_ONE and a valid quantity correctly pass validation"""
        specs = self.create_test_specs(q_groups=ZERO_OR_ONE, q_datasets=ZERO_OR_ONE, q_links=ZERO_OR_ONE)
        self.configure_specs(specs)
        for n in [0, 1]:
            with self.subTest(quantity=n):
                builder = self.get_test_builder(n_groups=n, n_datasets=n, n_links=n)
                results = self.vmap.validate(builder)
                self.assertEqual(len(results), 0)

    def test_valid_fixed_quantity(self):
        """"Verify that groups/datasets/links with a correct fixed quantity correctly pass validation"""
        self.configure_specs(self.create_test_specs(q_groups=2, q_datasets=3, q_links=5))
        builder = self.get_test_builder(n_groups=2, n_datasets=3, n_links=5)
        results = self.vmap.validate(builder)
        self.assertEqual(len(results), 0)

    def test_missing_one_or_many_should_not_return_incorrect_quantity_error(self):
        """Verify that missing ONE_OR_MANY groups/datasets/links should not return an IncorrectQuantityError

        NOTE: a MissingDataType error should be returned instead
        """
        specs = self.create_test_specs(q_groups=ONE_OR_MANY, q_datasets=ONE_OR_MANY, q_links=ONE_OR_MANY)
        self.configure_specs(specs)
        builder = self.get_test_builder(n_groups=0, n_datasets=0, n_links=0)
        results = self.vmap.validate(builder)
        self.assertFalse(any(isinstance(e, IncorrectQuantityError) for e in results))

    def test_missing_fixed_quantity_should_not_return_incorrect_quantity_error(self):
        """Verify that missing groups/datasets/links should not return an IncorrectQuantityError"""
        self.configure_specs(self.create_test_specs(q_groups=5, q_datasets=3, q_links=2))
        builder = self.get_test_builder(0, 0, 0)
        results = self.vmap.validate(builder)
        self.assertFalse(any(isinstance(e, IncorrectQuantityError) for e in results))

    def test_incorrect_fixed_quantity_should_return_incorrect_quantity_error(self):
        """Verify that an incorrect quantity of groups/datasets/links should return an IncorrectQuantityError"""
        self.configure_specs(self.create_test_specs(q_groups=5, q_datasets=5, q_links=5))
        for n in [1, 2, 10]:
            with self.subTest(quantity=n):
                builder = self.get_test_builder(n_groups=n, n_datasets=n, n_links=n)
                results = self.vmap.validate(builder)
                self.assertEqual(len(results), 3)
                self.assertTrue(all(isinstance(e, IncorrectQuantityError) for e in results))

    def test_incorrect_zero_or_one_quantity_should_return_incorrect_quantity_error(self):
        """Verify that an incorrect ZERO_OR_ONE quantity of groups/datasets/links should return
        an IncorrectQuantityError
        """
        specs = self.create_test_specs(q_groups=ZERO_OR_ONE, q_datasets=ZERO_OR_ONE, q_links=ZERO_OR_ONE)
        self.configure_specs(specs)
        builder = self.get_test_builder(n_groups=2, n_datasets=2, n_links=2)
        results = self.vmap.validate(builder)
        self.assertEqual(len(results), 3)
        self.assertTrue(all(isinstance(e, IncorrectQuantityError) for e in results))

    def test_incorrect_quantity_error_message(self):
        """Verify that an IncorrectQuantityError includes the expected information in the message"""
        specs = self.create_test_specs(q_groups=2, q_datasets=ZERO_OR_MANY, q_links=ZERO_OR_MANY)
        self.configure_specs(specs)
        builder = self.get_test_builder(n_groups=7, n_datasets=0, n_links=0)
        results = self.vmap.validate(builder)
        self.assertEqual(len(results), 1)
        self.assertIsInstance(results[0], IncorrectQuantityError)
        message = str(results[0])
        self.assertTrue('expected a quantity of 2' in message)
        self.assertTrue('received 7' in message)


class TestDtypeValidation(TestCase):

    def set_up_spec(self, dtype):
        spec_catalog = SpecCatalog()
        spec = GroupSpec('A test group specification with a data type',
                         data_type_def='Bar',
                         datasets=[DatasetSpec('an example dataset', dtype, name='data')],
                         attributes=[AttributeSpec('attr1', 'an example attribute', dtype)])
        spec_catalog.register_spec(spec, 'test.yaml')
        self.namespace = SpecNamespace(
            'a test namespace', CORE_NAMESPACE, [{'source': 'test.yaml'}], version='0.1.0', catalog=spec_catalog)
        self.vmap = ValidatorMap(self.namespace)

    def test_ascii_for_utf8(self):
        """Test that validator allows ASCII data where UTF8 is specified."""
        self.set_up_spec('text')
        value = b'an ascii string'
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': value},
                                   datasets=[DatasetBuilder('data', value)])
        results = self.vmap.validate(bar_builder)
        self.assertEqual(len(results), 0)

    def test_utf8_for_ascii(self):
        """Test that validator does not allow UTF8 where ASCII is specified."""
        self.set_up_spec('bytes')
        value = 'a utf8 string'
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': value},
                                   datasets=[DatasetBuilder('data', value)])
        results = self.vmap.validate(bar_builder)
        result_strings = set([str(s) for s in results])
        expected_errors = {"Bar/attr1 (my_bar.attr1): incorrect type - expected 'bytes', got 'utf'",
                           "Bar/data (my_bar/data): incorrect type - expected 'bytes', got 'utf'"}
        self.assertEqual(result_strings, expected_errors)

    def test_int64_for_int8(self):
        """Test that validator allows int64 data where int8 is specified."""
        self.set_up_spec('int8')
        value = np.int64(1)
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': value},
                                   datasets=[DatasetBuilder('data', value)])
        results = self.vmap.validate(bar_builder)
        self.assertEqual(len(results), 0)

    def test_int8_for_int64(self):
        """Test that validator does not allow int8 data where int64 is specified."""
        self.set_up_spec('int64')
        value = np.int8(1)
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': value},
                                   datasets=[DatasetBuilder('data', value)])
        results = self.vmap.validate(bar_builder)
        result_strings = set([str(s) for s in results])
        expected_errors = {"Bar/attr1 (my_bar.attr1): incorrect type - expected 'int64', got 'int8'",
                           "Bar/data (my_bar/data): incorrect type - expected 'int64', got 'int8'"}
        self.assertEqual(result_strings, expected_errors)

    def test_int64_for_numeric(self):
        """Test that validator allows int64 data where numeric is specified."""
        self.set_up_spec('numeric')
        value = np.int64(1)
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': value},
                                   datasets=[DatasetBuilder('data', value)])
        results = self.vmap.validate(bar_builder)
        self.assertEqual(len(results), 0)

    def test_bool_for_numeric(self):
        """Test that validator does not allow bool data where numeric is specified."""
        self.set_up_spec('numeric')
        value = True
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': value},
                                   datasets=[DatasetBuilder('data', value)])
        results = self.vmap.validate(bar_builder)
        result_strings = set([str(s) for s in results])
        expected_errors = {"Bar/attr1 (my_bar.attr1): incorrect type - expected 'numeric', got 'bool'",
                           "Bar/data (my_bar/data): incorrect type - expected 'numeric', got 'bool'"}
        self.assertEqual(result_strings, expected_errors)

    def test_np_bool_for_bool(self):
        """Test that validator allows np.bool_ data where bool is specified."""
        self.set_up_spec('bool')
        value = np.bool_(True)
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': value},
                                   datasets=[DatasetBuilder('data', value)])
        results = self.vmap.validate(bar_builder)
        self.assertEqual(len(results), 0)

    def test_python_float_for_float64(self):
        """Test that validator allows Python float data where float64 is specified."""
        self.set_up_spec('float64')
        value = 1.0
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': value},
                                   datasets=[DatasetBuilder('data', value)])
        results = self.vmap.validate(bar_builder)
        self.assertEqual(len(results), 0)

    def test_python_int_for_int64(self):
        """Test that validator allows Python int data where int64 is specified."""
        self.set_up_spec('int64')
        value = 1
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': value},
                                   datasets=[DatasetBuilder('data', value)])
        results = self.vmap.validate(bar_builder)
        self.assertEqual(len(results), 0)

    def test_python_float_for_float32(self):
        """Test that validator allows Python float data where float (float32) is specified."""
        self.set_up_spec('float')
        value = 1.0
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': value},
                                   datasets=[DatasetBuilder('data', value)])
        results = self.vmap.validate(bar_builder)
        self.assertEqual(len(results), 0)

    def test_python_int_for_int32(self):
        """Test that validator allows Python int data where int (int32) is specified."""
        self.set_up_spec('int')
        value = 1
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': value},
                                   datasets=[DatasetBuilder('data', value)])
        results = self.vmap.validate(bar_builder)
        self.assertEqual(len(results), 0)

    def test_scalar_compound_dtype(self):
        """Test that validator allows scalar compound dtype data where a compound dtype is specified."""
        spec_catalog = SpecCatalog()
        dtype = [DtypeSpec('x', doc='x', dtype='int'), DtypeSpec('y', doc='y', dtype='float')]
        spec = GroupSpec('A test group specification with a data type',
                         data_type_def='Bar',
                         datasets=[DatasetSpec('an example dataset', dtype, name='data',)],
                         attributes=[AttributeSpec('attr1', 'an example attribute', 'text',)])
        spec_catalog.register_spec(spec, 'test2.yaml')
        self.namespace = SpecNamespace(
            'a test namespace', CORE_NAMESPACE, [{'source': 'test2.yaml'}], version='0.1.0', catalog=spec_catalog)
        self.vmap = ValidatorMap(self.namespace)

        value = np.array((1, 2.2), dtype=[('x', 'int'), ('y', 'float')])
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': 'test'},
                                   datasets=[DatasetBuilder(name='data',
                                                            data=value,
                                                            dtype=[DtypeSpec('x', doc='x', dtype='int'),
                                                                   DtypeSpec('y', doc='y', dtype='float'),],),])
        results = self.vmap.validate(bar_builder)
        self.assertEqual(len(results), 0)

class TestReferenceValidation(ValidatorTestBase):
    def getSpecs(self):
        qux_spec = DatasetSpec(
            doc='a simple scalar dataset',
            data_type_def='Qux',
            dtype='int',
            shape=None
        )
        bar_spec = GroupSpec('A test group specification with a reference dataset',
                         data_type_def='Bar',
                         datasets=[DatasetSpec('an example dataset',
                                               dtype=RefSpec('Qux', reftype='object'),
                                               name='data',
                                               shape=(None, ))],
                         attributes=[AttributeSpec('attr1',
                                                   'an example attribute',
                                                   dtype=RefSpec('Qux', reftype='object'),
                                                   shape=(None, ))])
        return (qux_spec, bar_spec)

    def test_invalid_reference(self):
        """Test that validator does not allow another data type where a reference is specified."""
        value = np.array([1.0, 2.0, 3.0])
        bar_builder = GroupBuilder('my_bar',
                                    attributes={'data_type': 'Bar', 'attr1': value},
                                    datasets=[DatasetBuilder('data', value)])
        results = self.vmap.validate(bar_builder)
        result_strings = set([str(s) for s in results])
        expected_errors = {"Bar/attr1 (my_bar.attr1): incorrect type - expected 'object reference', got 'float64'",
                           "Bar/data (my_bar/data): incorrect type - expected 'object reference', got 'float64'"}
        self.assertEqual(result_strings, expected_errors)

class Test1DArrayValidation(TestCase):

    def set_up_spec(self, dtype):
        spec_catalog = SpecCatalog()
        spec = GroupSpec('A test group specification with a data type',
                         data_type_def='Bar',
                         datasets=[DatasetSpec('an example dataset', dtype, name='data', shape=(None, ))],
                         attributes=[AttributeSpec('attr1', 'an example attribute', dtype, shape=(None, ))])
        spec_catalog.register_spec(spec, 'test.yaml')
        self.namespace = SpecNamespace(
            'a test namespace', CORE_NAMESPACE, [{'source': 'test.yaml'}], version='0.1.0', catalog=spec_catalog)
        self.vmap = ValidatorMap(self.namespace)

    def test_scalar(self):
        """Test that validator does not allow a scalar where an array is specified."""
        self.set_up_spec('text')
        value = 'a string'
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': value},
                                   datasets=[DatasetBuilder('data', value)])
        results = self.vmap.validate(bar_builder)
        result_strings = set([str(s) for s in results])
        expected_errors = {("Bar/attr1 (my_bar.attr1): incorrect shape - expected an array of shape '(None,)', "
                            "got non-array data 'a string'"),
                           ("Bar/data (my_bar/data): incorrect shape - expected an array of shape '(None,)', "
                            "got non-array data 'a string'")}
        self.assertEqual(result_strings, expected_errors)

    def test_empty_list(self):
        """Test that validator allows an empty list where an array is specified."""
        self.set_up_spec('text')
        value = []
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': value},
                                   datasets=[DatasetBuilder('data', value)])
        results = self.vmap.validate(bar_builder)
        self.assertEqual(len(results), 0)

    def test_empty_nparray(self):
        """Test that validator allows an empty numpy array where an array is specified."""
        self.set_up_spec('text')
        value = np.array([])  # note: dtype is float64
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': value},
                                   datasets=[DatasetBuilder('data', value)])
        results = self.vmap.validate(bar_builder)
        self.assertEqual(len(results), 0)

    # TODO test shape validation more completely


class TestStringDatetime(TestCase):

    def test_str_coincidental_isodatetime(self):
        """Test validation of a text spec allows a string that coincidentally matches the isodatetime format."""
        spec_catalog = SpecCatalog()
        spec = GroupSpec(
            doc='A test group specification with a data type',
            data_type_def='Bar',
            datasets=[
                DatasetSpec(doc='an example scalar dataset', dtype="text", name='data1'),
                DatasetSpec(doc='an example 1D dataset', dtype="text", name='data2', shape=(None, )),
                DatasetSpec(
                    doc='an example 1D compound dtype dataset',
                    dtype=[
                        DtypeSpec('x', doc='x', dtype='int'),
                        DtypeSpec('y', doc='y', dtype='text'),
                    ],
                    name='data3',
                    shape=(None, ),
                ),
            ],
            attributes=[
                AttributeSpec(name='attr1', doc='an example scalar attribute', dtype="text"),
                AttributeSpec(name='attr2', doc='an example 1D attribute', dtype="text", shape=(None, )),
            ]
        )
        spec_catalog.register_spec(spec, 'test.yaml')
        namespace = SpecNamespace(
            'a test namespace', CORE_NAMESPACE, [{'source': 'test.yaml'}], version='0.1.0', catalog=spec_catalog
        )
        vmap = ValidatorMap(namespace)

        bar_builder = GroupBuilder(
            name='my_bar',
            attributes={'data_type': 'Bar', 'attr1': "2023-01-01", 'attr2': ["2023-01-01"]},
            datasets=[
                DatasetBuilder(name='data1', data="2023-01-01"),
                DatasetBuilder(name='data2', data=["2023-01-01"]),
                DatasetBuilder(
                    name='data3',
                    data=[(1, "2023-01-01")],
                    dtype=[
                        DtypeSpec('x', doc='x', dtype='int'),
                        DtypeSpec('y', doc='y', dtype='text'),
                    ],
                ),
            ],
        )
        results = vmap.validate(bar_builder)
        self.assertEqual(len(results), 0)


class TestLinkable(TestCase):

    def set_up_spec(self):
        spec_catalog = SpecCatalog()
        typed_dataset_spec = DatasetSpec('A typed dataset', data_type_def='Foo')
        typed_group_spec = GroupSpec('A typed group', data_type_def='Bar')
        spec = GroupSpec('A test group specification with a data type',
                         data_type_def='Baz',
                         datasets=[
                             DatasetSpec('A linkable child dataset', name='untyped_linkable_ds',
                                         linkable=True, quantity=ZERO_OR_ONE),
                             DatasetSpec('A non-linkable child dataset', name='untyped_nonlinkable_ds',
                                         linkable=False, quantity=ZERO_OR_ONE),
                             DatasetSpec('A linkable child dataset', data_type_inc='Foo',
                                         name='typed_linkable_ds', linkable=True, quantity=ZERO_OR_ONE),
                             DatasetSpec('A non-linkable child dataset', data_type_inc='Foo',
                                         name='typed_nonlinkable_ds', linkable=False, quantity=ZERO_OR_ONE),
                         ],
                         groups=[
                             GroupSpec('A linkable child group', name='untyped_linkable_group',
                                       linkable=True, quantity=ZERO_OR_ONE),
                             GroupSpec('A non-linkable child group', name='untyped_nonlinkable_group',
                                       linkable=False, quantity=ZERO_OR_ONE),
                             GroupSpec('A linkable child group', data_type_inc='Bar',
                                       name='typed_linkable_group', linkable=True, quantity=ZERO_OR_ONE),
                             GroupSpec('A non-linkable child group', data_type_inc='Bar',
                                       name='typed_nonlinkable_group', linkable=False, quantity=ZERO_OR_ONE),
                         ])
        spec_catalog.register_spec(spec, 'test.yaml')
        spec_catalog.register_spec(typed_dataset_spec, 'test.yaml')
        spec_catalog.register_spec(typed_group_spec, 'test.yaml')
        self.namespace = SpecNamespace(
            'a test namespace', CORE_NAMESPACE, [{'source': 'test.yaml'}], version='0.1.0', catalog=spec_catalog)
        self.vmap = ValidatorMap(self.namespace)

    def validate_linkability(self, link, expect_error):
        """Execute a linkability test and assert whether or not an IllegalLinkError is returned"""
        self.set_up_spec()
        builder = GroupBuilder('my_baz', attributes={'data_type': 'Baz'}, links=[link])
        result = self.vmap.validate(builder)
        if expect_error:
            self.assertEqual(len(result), 1)
            self.assertIsInstance(result[0], IllegalLinkError)
        else:
            self.assertEqual(len(result), 0)

    def test_untyped_linkable_dataset_accepts_link(self):
        """Test that the validator accepts a link when the spec has an untyped linkable dataset"""
        link = LinkBuilder(name='untyped_linkable_ds', builder=DatasetBuilder('foo'))
        self.validate_linkability(link, expect_error=False)

    def test_untyped_nonlinkable_dataset_does_not_accept_link(self):
        """Test that the validator returns an IllegalLinkError when the spec has an untyped non-linkable dataset"""
        link = LinkBuilder(name='untyped_nonlinkable_ds', builder=DatasetBuilder('foo'))
        self.validate_linkability(link, expect_error=True)

    def test_typed_linkable_dataset_accepts_link(self):
        """Test that the validator accepts a link when the spec has a typed linkable dataset"""
        link = LinkBuilder(name='typed_linkable_ds',
                           builder=DatasetBuilder('foo', attributes={'data_type': 'Foo'}))
        self.validate_linkability(link, expect_error=False)

    def test_typed_nonlinkable_dataset_does_not_accept_link(self):
        """Test that the validator returns an IllegalLinkError when the spec has a typed non-linkable dataset"""
        link = LinkBuilder(name='typed_nonlinkable_ds',
                           builder=DatasetBuilder('foo', attributes={'data_type': 'Foo'}))
        self.validate_linkability(link, expect_error=True)

    def test_untyped_linkable_group_accepts_link(self):
        """Test that the validator accepts a link when the spec has an untyped linkable group"""
        link = LinkBuilder(name='untyped_linkable_group', builder=GroupBuilder('foo'))
        self.validate_linkability(link, expect_error=False)

    def test_untyped_nonlinkable_group_does_not_accept_link(self):
        """Test that the validator returns an IllegalLinkError when the spec has an untyped non-linkable group"""
        link = LinkBuilder(name='untyped_nonlinkable_group', builder=GroupBuilder('foo'))
        self.validate_linkability(link, expect_error=True)

    def test_typed_linkable_group_accepts_link(self):
        """Test that the validator accepts a link when the spec has a typed linkable group"""
        link = LinkBuilder(name='typed_linkable_group',
                           builder=GroupBuilder('foo', attributes={'data_type': 'Bar'}))
        self.validate_linkability(link, expect_error=False)

    def test_typed_nonlinkable_group_does_not_accept_link(self):
        """Test that the validator returns an IllegalLinkError when the spec has a typed non-linkable group"""
        link = LinkBuilder(name='typed_nonlinkable_group',
                           builder=GroupBuilder('foo', attributes={'data_type': 'Bar'}))
        self.validate_linkability(link, expect_error=True)

    @mock.patch("hdmf.validate.validator.DatasetValidator.validate")
    def test_should_not_validate_illegally_linked_objects(self, mock_validator):
        """Test that an illegally linked child dataset is not validated

        Note: this behavior is expected to change in the future:
        https://github.com/hdmf-dev/hdmf/issues/516
        """
        self.set_up_spec()
        typed_link = LinkBuilder(name='typed_nonlinkable_ds',
                                 builder=DatasetBuilder('foo', attributes={'data_type': 'Foo'}))
        untyped_link = LinkBuilder(name='untyped_nonlinkable_ds', builder=DatasetBuilder('foo'))
        builder = GroupBuilder('my_baz', attributes={'data_type': 'Baz'}, links=[typed_link, untyped_link])
        _ = self.vmap.validate(builder)
        assert not mock_validator.called


class TestMultipleNamedChildrenOfSameType(TestCase):
    """When a group has multiple named children of the same type (such as X, Y,
    and Z VectorData), they all need to be validated.
    """

    def set_up_spec(self):
        spec_catalog = SpecCatalog()
        dataset_spec = DatasetSpec('A dataset', data_type_def='Foo')
        group_spec = GroupSpec('A group', data_type_def='Bar')
        spec = GroupSpec('A test group specification with a data type',
                         data_type_def='Baz',
                         datasets=[
                             DatasetSpec('Child Dataset A', name='a', data_type_inc='Foo'),
                             DatasetSpec('Child Dataset B', name='b', data_type_inc='Foo'),
                         ],
                         groups=[
                             GroupSpec('Child Group X', name='x', data_type_inc='Bar'),
                             GroupSpec('Child Group Y', name='y', data_type_inc='Bar'),
                         ])
        spec_catalog.register_spec(spec, 'test.yaml')
        spec_catalog.register_spec(dataset_spec, 'test.yaml')
        spec_catalog.register_spec(group_spec, 'test.yaml')
        self.namespace = SpecNamespace(
            'a test namespace', CORE_NAMESPACE, [{'source': 'test.yaml'}], version='0.1.0', catalog=spec_catalog)
        self.vmap = ValidatorMap(self.namespace)

    def validate_multiple_children(self, dataset_names, group_names):
        """Utility function to validate a builder with the specified named dataset and group children"""
        self.set_up_spec()
        datasets = [DatasetBuilder(ds, attributes={'data_type': 'Foo'}) for ds in dataset_names]
        groups = [GroupBuilder(gr, attributes={'data_type': 'Bar'}) for gr in group_names]
        builder = GroupBuilder('my_baz', attributes={'data_type': 'Baz'},
                               datasets=datasets, groups=groups)
        return self.vmap.validate(builder)

    def test_missing_first_dataset_should_return_error(self):
        """Test that the validator returns a MissingDataType error if the first dataset is missing"""
        result = self.validate_multiple_children(['b'], ['x', 'y'])
        self.assertEqual(len(result), 1)
        self.assertIsInstance(result[0], MissingDataType)

    def test_missing_last_dataset_should_return_error(self):
        """Test that the validator returns a MissingDataType error if the last dataset is missing"""
        result = self.validate_multiple_children(['a'], ['x', 'y'])
        self.assertEqual(len(result), 1)
        self.assertIsInstance(result[0], MissingDataType)

    def test_missing_first_group_should_return_error(self):
        """Test that the validator returns a MissingDataType error if the first group is missing"""
        result = self.validate_multiple_children(['a', 'b'], ['y'])
        self.assertEqual(len(result), 1)
        self.assertIsInstance(result[0], MissingDataType)

    def test_missing_last_group_should_return_error(self):
        """Test that the validator returns a MissingDataType error if the last group is missing"""
        result = self.validate_multiple_children(['a', 'b'], ['x'])
        self.assertEqual(len(result), 1)
        self.assertIsInstance(result[0], MissingDataType)

    def test_no_errors_when_all_children_satisfied(self):
        """Test that the validator does not return an error if all child specs are satisfied"""
        result = self.validate_multiple_children(['a', 'b'], ['x', 'y'])
        self.assertEqual(len(result), 0)


class TestNamedSubspecTakesPrecedenceOverWildcard(TestCase):
    """A builder whose name matches a named sub-spec is validated against that
    sub-spec instead of falling through to an unnamed sibling wildcard spec of a
    parent type. See https://github.com/hdmf-dev/hdmf/issues/1554
    """

    def set_up_spec(self, named_spec_quantity):
        spec_catalog = SpecCatalog()
        base_spec = DatasetSpec('A base vector', data_type_def='BaseVector', dtype='int')
        typed_spec = DatasetSpec('A typed vector', data_type_def='TypedVector', data_type_inc='BaseVector')
        container_spec = GroupSpec(
            'A container holding vectors',
            data_type_def='Container',
            datasets=[
                DatasetSpec('Any number of vectors', data_type_inc='BaseVector', quantity=ZERO_OR_MANY),
                DatasetSpec('A named typed vector', name='col1', data_type_inc='TypedVector',
                            quantity=named_spec_quantity),
            ],
        )
        for spec in (base_spec, typed_spec, container_spec):
            spec_catalog.register_spec(spec, 'test.yaml')
        self.namespace = SpecNamespace(
            'a test namespace', CORE_NAMESPACE, [{'source': 'test.yaml'}], version='0.1.0', catalog=spec_catalog)
        self.vmap = ValidatorMap(self.namespace)

    def validate_datasets(self, dataset_names_and_types, named_spec_quantity=ZERO_OR_ONE):
        """Validate a Container builder holding the given (name, data_type) datasets"""
        self.set_up_spec(named_spec_quantity)
        datasets = [DatasetBuilder(name, [1, 2, 3], attributes={'data_type': data_type})
                    for name, data_type in dataset_names_and_types]
        builder = GroupBuilder('my_container', attributes={'data_type': 'Container'}, datasets=datasets)
        return self.vmap.validate(builder)

    def test_named_subspec_with_matching_type_is_valid(self):
        """A builder named col1 whose type matches the named spec validates cleanly"""
        result = self.validate_datasets([('col1', 'TypedVector')])
        self.assertEqual(result, [])

    def test_optional_named_subspec_with_wrong_type_returns_error(self):
        """A builder named col1 of the wildcard's parent type does not fall through to
        the wildcard spec, so the type mismatch is reported
        """
        result = self.validate_datasets([('col1', 'BaseVector')])
        self.assertEqual(len(result), 1)
        self.assertIsInstance(result[0], IncorrectDataType)
        self.assertEqual(result[0].name, 'Container/col1')
        self.assertEqual(result[0].reason, "incorrect data_type - expected 'TypedVector', got 'BaseVector'")

    def test_required_named_subspec_with_wrong_type_returns_error(self):
        """The same mismatch is reported when the named spec is required"""
        result = self.validate_datasets([('col1', 'BaseVector')], named_spec_quantity=1)
        self.assertTrue(any(isinstance(error, IncorrectDataType) for error in result))

    def test_unnamed_builder_still_matches_wildcard(self):
        """A builder whose name does not match the named spec still matches the wildcard"""
        result = self.validate_datasets([('other', 'BaseVector')])
        self.assertEqual(result, [])

    def test_named_and_wildcard_builders_together_are_valid(self):
        """Both specs are satisfied when each builder has the right type"""
        result = self.validate_datasets([('col1', 'TypedVector'), ('other', 'BaseVector')])
        self.assertEqual(result, [])


class TestLinkAndChildMatchingDataType(TestCase):
    """If a link and a child dataset/group have the same specified data type,
    both the link and the child need to be validated
    """

    def set_up_spec(self):
        spec_catalog = SpecCatalog()
        dataset_spec = DatasetSpec('A dataset', data_type_def='Foo')
        group_spec = GroupSpec('A group', data_type_def='Bar')
        spec = GroupSpec('A test group specification with a data type',
                         data_type_def='Baz',
                         datasets=[
                             DatasetSpec('Child Dataset', name='dataset', data_type_inc='Foo'),
                         ],
                         groups=[
                             GroupSpec('Child Group', name='group', data_type_inc='Bar'),
                         ],
                         links=[
                             LinkSpec('Linked Dataset', name='dataset_link', target_type='Foo'),
                             LinkSpec('Linked Dataset', name='group_link', target_type='Bar')
                         ])
        spec_catalog.register_spec(spec, 'test.yaml')
        spec_catalog.register_spec(dataset_spec, 'test.yaml')
        spec_catalog.register_spec(group_spec, 'test.yaml')
        self.namespace = SpecNamespace(
            'a test namespace', CORE_NAMESPACE, [{'source': 'test.yaml'}], version='0.1.0', catalog=spec_catalog)
        self.vmap = ValidatorMap(self.namespace)

    def validate_matching_link_data_type_case(self, datasets, groups, links):
        """Execute validation against a group builder using the provided group
        children and verify that a MissingDataType error is returned
        """
        self.set_up_spec()
        builder = GroupBuilder('my_baz', attributes={'data_type': 'Baz'},
                               datasets=datasets, groups=groups, links=links)
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 1)
        self.assertIsInstance(result[0], MissingDataType)

    def test_error_on_missing_child_dataset(self):
        """Test that a MissingDataType is returned when the child dataset is missing"""
        datasets = []
        groups = [GroupBuilder('group', attributes={'data_type': 'Bar'})]
        links = [
            LinkBuilder(name='dataset_link', builder=DatasetBuilder('foo', attributes={'data_type': 'Foo'})),
            LinkBuilder(name='group_link', builder=GroupBuilder('bar', attributes={'data_type': 'Bar'}))
        ]
        self.validate_matching_link_data_type_case(datasets, groups, links)

    def test_error_on_missing_linked_dataset(self):
        """Test that a MissingDataType is returned when the linked dataset is missing"""
        datasets = [DatasetBuilder('dataset', attributes={'data_type': 'Foo'})]
        groups = [GroupBuilder('group', attributes={'data_type': 'Bar'})]
        links = [
            LinkBuilder(name='group_link', builder=GroupBuilder('bar', attributes={'data_type': 'Bar'}))
        ]
        self.validate_matching_link_data_type_case(datasets, groups, links)

    def test_error_on_missing_group(self):
        """Test that a MissingDataType is returned when the child group is missing"""
        self.set_up_spec()
        datasets = [DatasetBuilder('dataset', attributes={'data_type': 'Foo'})]
        groups = []
        links = [
            LinkBuilder(name='dataset_link', builder=DatasetBuilder('foo', attributes={'data_type': 'Foo'})),
            LinkBuilder(name='group_link', builder=GroupBuilder('bar', attributes={'data_type': 'Bar'}))
        ]
        self.validate_matching_link_data_type_case(datasets, groups, links)

    def test_error_on_missing_linked_group(self):
        """Test that a MissingDataType is returned when the linked group is missing"""
        self.set_up_spec()
        datasets = [DatasetBuilder('dataset', attributes={'data_type': 'Foo'})]
        groups = [GroupBuilder('group', attributes={'data_type': 'Bar'})]
        links = [
            LinkBuilder(name='dataset_link', builder=DatasetBuilder('foo', attributes={'data_type': 'Foo'}))
        ]
        self.validate_matching_link_data_type_case(datasets, groups, links)


class TestSubtypeFromAnotherNamespace(TestCase):

    def test_device_subtype_from_another_extension(self):
        """Test that a Device subtype from one extension is accepted as the device of an ImagingPlane when
        validating against another extension that does not include the first one"""
        other_extension_catalog = SpecCatalog()
        other_extension_catalog.register_spec(GroupSpec('A device', data_type_def='Device'), 'core.yaml')
        imaging_plane_spec = GroupSpec('An imaging plane', data_type_def='ImagingPlane',
                                       links=[LinkSpec('The device used', name='device', target_type='Device')])
        other_extension_catalog.register_spec(imaging_plane_spec, 'core.yaml')
        other_extension = SpecNamespace('another extension', 'ndx-other-extension', [{'namespace': CORE_NAMESPACE}],
                                        version='0.1.0', catalog=other_extension_catalog)

        device_extension_catalog = SpecCatalog()
        custom_device_spec = GroupSpec('A custom device', data_type_def='CustomDevice', data_type_inc='Device')
        device_extension_catalog.register_spec(custom_device_spec, 'ndx-custom-device.yaml')
        schema = [{'namespace': CORE_NAMESPACE}, {'source': 'ndx-custom-device.yaml'}]
        device_extension = SpecNamespace('an extension with a custom device', 'ndx-custom-device', schema,
                                         version='0.1.0', catalog=device_extension_catalog)

        ns_catalog = NamespaceCatalog()
        ns_catalog.add_namespace(other_extension.name, other_extension)
        ns_catalog.add_namespace(device_extension.name, device_extension)

        custom_device = GroupBuilder('custom_device',
                                     attributes={'data_type': 'CustomDevice', 'namespace': 'ndx-custom-device'})
        imaging_plane = GroupBuilder('imaging_plane', attributes={'data_type': 'ImagingPlane'},
                                     links=[LinkBuilder(name='device', builder=custom_device)])

        result = ValidatorMap(other_extension).validate(imaging_plane)
        self.assertEqual(result, [])


class TestMultipleChildrenAtDifferentLevelsOfInheritance(TestCase):
    """When multiple children can satisfy multiple specs due to data_type
    inheritance, the validation needs to carefully match builders against specs
    """

    def set_up_spec(self):
        spec_catalog = SpecCatalog()
        dataset_spec = DatasetSpec('A dataset', data_type_def='Foo')
        sub_dataset_spec = DatasetSpec('An Inheriting Dataset',
                                       data_type_def='Bar', data_type_inc='Foo')
        spec = GroupSpec('A test group specification with a data type',
                         data_type_def='Baz',
                         datasets=[
                             DatasetSpec('Child Dataset', data_type_inc='Foo'),
                             DatasetSpec('Child Dataset', data_type_inc='Bar'),
                         ])
        spec_catalog.register_spec(spec, 'test.yaml')
        spec_catalog.register_spec(dataset_spec, 'test.yaml')
        spec_catalog.register_spec(sub_dataset_spec, 'test.yaml')
        self.namespace = SpecNamespace(
            'a test namespace', CORE_NAMESPACE, [{'source': 'test.yaml'}], version='0.1.0', catalog=spec_catalog)
        self.vmap = ValidatorMap(self.namespace)

    def test_error_returned_when_child_at_highest_level_missing(self):
        """Test that a MissingDataType error is returned when the dataset at
        the highest level of the inheritance hierarchy is missing
        """
        self.set_up_spec()
        datasets = [
            DatasetBuilder('bar', attributes={'data_type': 'Bar'})
        ]
        builder = GroupBuilder('my_baz', attributes={'data_type': 'Baz'}, datasets=datasets)
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 1)
        self.assertIsInstance(result[0], MissingDataType)

    def test_error_returned_when_child_at_lowest_level_missing(self):
        """Test that a MissingDataType error is returned when the dataset at
        the lowest level of the inheritance hierarchy is missing
        """
        self.set_up_spec()
        datasets = [
            DatasetBuilder('foo', attributes={'data_type': 'Foo'})
        ]
        builder = GroupBuilder('my_baz', attributes={'data_type': 'Baz'}, datasets=datasets)
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 1)
        self.assertIsInstance(result[0], MissingDataType)

    def test_both_levels_of_hierarchy_validated(self):
        """Test that when both required children at separate levels of
        inheritance hierarchy are present, both child specs are satisfied
        """
        self.set_up_spec()
        datasets = [
            DatasetBuilder('foo', attributes={'data_type': 'Foo'}),
            DatasetBuilder('bar', attributes={'data_type': 'Bar'})
        ]
        builder = GroupBuilder('my_baz', attributes={'data_type': 'Baz'}, datasets=datasets)
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 0)

    @skip("Functionality not yet supported")
    def test_both_levels_of_hierarchy_validated_inverted_order(self):
        """Test that when both required children at separate levels of
        inheritance hierarchy are present, both child specs are satisfied.
        This should work no matter what the order of the builders.
        """
        self.set_up_spec()
        datasets = [
            DatasetBuilder('bar', attributes={'data_type': 'Bar'}),
            DatasetBuilder('foo', attributes={'data_type': 'Foo'})
        ]
        builder = GroupBuilder('my_baz', attributes={'data_type': 'Baz'}, datasets=datasets)
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 0)


class TestExtendedIncDataTypes(TestCase):
    """Test validation against specs where a data type is included via data_type_inc
    and modified by adding new fields or constraining existing fields but is not
    defined as a new type via data_type_inc.

    For the purpose of this test class: we are calling a data type which is nested
    inside a group an "inner" data type. When an inner data type inherits from a data type
    via data_type_inc and has fields that are either added or modified from the base
    data type, we are labeling that data type as an "extension". When the inner data
    type extension does not define a new data type via data_type_def we say that it is
    an "anonymous extension".

    Anonymous data type extensions should be avoided in for new specs, but
    it does occur in existing nwb
    specs, so we need to allow and validate against it.
    One example is the `Units.spike_times` dataset attached to Units in the `core`
    nwb namespace, which extends `VectorData` via neurodata_type_inc but adds a new
    attribute named `resolution` without defining a new data type via neurodata_type_def.
    """

    def setup_spec(self):
        """Prepare a set of specs for tests which includes an anonymous data type extension"""
        spec_catalog = SpecCatalog()
        attr_foo = AttributeSpec(name='foo', doc='an attribute', dtype='text')
        attr_bar = AttributeSpec(name='bar', doc='an attribute', dtype='numeric')
        d1_spec = DatasetSpec(doc='type D1', data_type_def='D1', dtype='numeric',
                              attributes=[attr_foo])
        d2_spec = DatasetSpec(doc='type D2', data_type_def='D2', data_type_inc="D1")
        g1_spec = GroupSpec(doc='type G1', data_type_def='G1',
                            datasets=[DatasetSpec(doc='D1 extension', data_type_inc="D1",
                                                  attributes=[attr_foo, attr_bar])])
        for spec in [d1_spec, d2_spec, g1_spec]:
            spec_catalog.register_spec(spec, 'test.yaml')
        self.namespace = SpecNamespace('a test namespace', CORE_NAMESPACE,
                                       [{'source': 'test.yaml'}], version='0.1.0', catalog=spec_catalog)
        ns_catalog = NamespaceCatalog()
        ns_catalog.add_namespace(self.namespace.name, self.namespace)
        ns_catalog.resolve_all_specs()
        self.vmap = ValidatorMap(self.namespace)

    def test_missing_additional_attribute_on_anonymous_data_type_extension(self):
        """Verify that a MissingError is returned when a required attribute from an
        anonymous extension is not present
        """
        self.setup_spec()
        dataset = DatasetBuilder('test_d1', 42.0, attributes={'data_type': 'D1', 'foo': 'xyz'})
        builder = GroupBuilder('test_g1', attributes={'data_type': 'G1'}, datasets=[dataset])
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 1)
        error = result[0]
        self.assertIsInstance(error, MissingError)
        self.assertTrue('G1/D1/bar' in str(error))

    def test_validate_child_type_against_anonymous_data_type_extension(self):
        """Verify that a MissingError is returned when a required attribute from an
        anonymous extension is not present on a data type which inherits from the data
        type included in the anonymous extension.
        """
        self.setup_spec()
        dataset = DatasetBuilder('test_d2', 42.0, attributes={'data_type': 'D2', 'foo': 'xyz'})
        builder = GroupBuilder('test_g1', attributes={'data_type': 'G1'}, datasets=[dataset])
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 1)
        error = result[0]
        self.assertIsInstance(error, MissingError)
        self.assertTrue('G1/D1/bar' in str(error))

    def test_redundant_attribute_in_spec(self):
        """Test that only one MissingError is returned when an attribute is missing
        which is redundantly defined in both a base data type and an inner data type
        """
        self.setup_spec()
        dataset = DatasetBuilder('test_d2', 42.0, attributes={'data_type': 'D2', 'bar': 5})
        builder = GroupBuilder('test_g1', attributes={'data_type': 'G1'}, datasets=[dataset])
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 1)


class TestReferenceDatasetsRoundTrip(ValidatorTestBase):
    """Test that no errors occur when when datasets containing references either in an
    array or as part of a compound type are written out to file, read back in, and
    then validated.

    In order to support lazy reading on loading, datasets containing references are
    wrapped in lazy-loading ReferenceResolver objects. These tests verify that the
    validator can work with these ReferenceResolver objects.
    """

    def setUp(self):
        self.filename = 'test_ref_dataset.h5'
        super().setUp()

    def tearDown(self):
        remove_test_file(self.filename)
        super().tearDown()

    def getSpecs(self):
        qux_spec = DatasetSpec(
            doc='a simple scalar dataset',
            data_type_def='Qux',
            dtype='int',
            shape=None
        )
        baz_spec = DatasetSpec(
            doc='a dataset with a compound datatype that includes a reference',
            data_type_def='Baz',
            dtype=[
                DtypeSpec('x', doc='x-value', dtype='int'),
                DtypeSpec('y', doc='y-ref', dtype=RefSpec('Qux', reftype='object'))
            ],
            shape=None
        )
        bar_spec = DatasetSpec(
            doc='a dataset of an array of references',
            dtype=RefSpec('Qux', reftype='object'),
            data_type_def='Bar',
            shape=(None,)
        )
        foo_spec = GroupSpec(
            doc='a base group for containing test datasets',
            data_type_def='Foo',
            datasets=[
                DatasetSpec(doc='optional Bar', data_type_inc="Bar", quantity=ZERO_OR_ONE),
                DatasetSpec(doc='optional Baz', data_type_inc="Baz", quantity=ZERO_OR_ONE),
                DatasetSpec(doc='multiple qux', data_type_inc="Qux", quantity=ONE_OR_MANY),
            ]
        )
        return (foo_spec, bar_spec, baz_spec, qux_spec)

    def runBuilderRoundTrip(self, builder):
        """Executes a round-trip test for a builder

        1. First writes the builder to file,
        2. next reads a new builder from disk
        3. and finally runs the builder through the validator.
        The test is successful if there are no validation errors."""
        ns_catalog = NamespaceCatalog()
        ns_catalog.add_namespace(self.namespace.name, self.namespace)
        typemap = TypeMap(ns_catalog)
        self.manager = BuildManager(typemap)

        with HDF5IO(self.filename, manager=self.manager, mode='w') as write_io:
            write_io.write_builder(builder)

        with HDF5IO(self.filename, manager=self.manager, mode='r') as read_io:
            read_builder = read_io.read_builder()
            errors = self.vmap.validate(read_builder)
            self.assertEqual(len(errors), 0, errors)

    def test_round_trip_validation_of_reference_dataset_array(self):
        """Verify that a dataset builder containing an array of references passes
        validation after a round trip"""
        qux1 = DatasetBuilder('q1', 5, attributes={'data_type': 'Qux'})
        qux2 = DatasetBuilder('q2', 10, attributes={'data_type': 'Qux'})
        bar = DatasetBuilder(
            name='bar',
            data=[ReferenceBuilder(qux1), ReferenceBuilder(qux2)],
            attributes={'data_type': 'Bar'},
            dtype='object'
        )
        foo = GroupBuilder(
            name='foo',
            datasets=[bar, qux1, qux2],
            attributes={'data_type': 'Foo'}
        )
        self.runBuilderRoundTrip(foo)

    def test_round_trip_validation_of_compound_dtype_with_reference(self):
        """Verify that a dataset builder containing data with a compound dtype
        containing a reference passes validation after a round trip"""
        qux1 = DatasetBuilder('q1', 5, attributes={'data_type': 'Qux'})
        qux2 = DatasetBuilder('q2', 10, attributes={'data_type': 'Qux'})
        baz = DatasetBuilder(
            name='baz',
            data=[(10, ReferenceBuilder(qux1))],
            dtype=[
                DtypeSpec('x', doc='x-value', dtype='int'),
                DtypeSpec('y', doc='y-ref', dtype=RefSpec('Qux', reftype='object'))
            ],
            attributes={'data_type': 'Baz'}
        )
        foo = GroupBuilder(
            name='foo',
            datasets=[baz, qux1, qux2],
            attributes={'data_type': 'Foo'}
        )
        self.runBuilderRoundTrip(foo)


class TestEmptyDataRoundTrip(ValidatorTestBase):
    """
    Test the special case of empty string datasets and attributes during validation
    """
    def setUp(self):
        self.filename = 'test_ref_dataset.h5'
        super().setUp()

    def tearDown(self):
        remove_test_file(self.filename)
        super().tearDown()

    def getSpecs(self):
        ret = GroupSpec('A test group specification with a data type',
                        data_type_def='Bar',
                        datasets=[DatasetSpec(name='data',
                                              doc='an example dataset',
                                              dtype='text',
                                              attributes=[AttributeSpec(
                                                  name='attr2',
                                                  doc='an example integer attribute',
                                                  dtype='int',
                                                  shape=(None,))]),
                                  DatasetSpec(name='dataInt',
                                              doc='an example int dataset',
                                              dtype='int',
                                              attributes=[])
                                  ],
                        attributes=[AttributeSpec(name='attr1',
                                                  doc='an example string attribute',
                                                  dtype='text',
                                                  shape=(None,))])
        return (ret,)

    def runBuilderRoundTrip(self, builder):
        """Executes a round-trip test for a builder

        1. First writes the builder to file,
        2. next reads a new builder from disk
        3. and finally runs the builder through the validator.
        The test is successful if there are no validation errors."""
        ns_catalog = NamespaceCatalog()
        ns_catalog.add_namespace(self.namespace.name, self.namespace)
        typemap = TypeMap(ns_catalog)
        self.manager = BuildManager(typemap)

        with HDF5IO(self.filename, manager=self.manager, mode='w') as write_io:
            write_io.write_builder(builder)

        with HDF5IO(self.filename, manager=self.manager, mode='r') as read_io:
            read_builder = read_io.read_builder()
            errors = self.vmap.validate(read_builder)
            self.assertEqual(len(errors), 0, errors)

    def test_empty_string_attribute(self):
        """Verify that we can determine dtype for empty string attribute during validation"""
        builder = GroupBuilder('my_bar',
                               attributes={'data_type': 'Bar', 'attr1': []},  # <-- Empty string attribute
                               datasets=[DatasetBuilder(name='data', data=['text1', 'text2'],
                                                        attributes={'attr2': [10, ]}),
                                         DatasetBuilder(name='dataInt', data=[5, ])
                                         ])
        self.runBuilderRoundTrip(builder)

    def test_empty_string_dataset(self):
        """Verify that we can determine dtype for empty string dataset during validation"""
        builder = GroupBuilder('my_bar',
                               attributes={'data_type': 'Bar', 'attr1': ['text1', 'text2']},
                               datasets=[DatasetBuilder(name='data',    # <-- Empty string dataset
                                                        data=[],
                                                        dtype='text',
                                                        attributes={'attr2': [10, ]}),
                                         DatasetBuilder(name='dataInt', data=[5, ])
                                         ])
        self.runBuilderRoundTrip(builder)

    def test_empty_int_attribute(self):
        """Verify that we can determine dtype for empty integer attribute  during validation"""
        builder = GroupBuilder('my_bar',
                               attributes={'data_type': 'Bar', 'attr1': ['text1', 'text2']},
                               datasets=[DatasetBuilder(name='data', data=['text1', 'text2'],
                                                        attributes={'attr2': []}  # <-- Empty integer attribute
                                                        ),
                                         DatasetBuilder(name='dataInt', data=[5, ])
                                         ])
        self.runBuilderRoundTrip(builder)

    def test_empty_int_dataset(self):
        """Verify that a dataset builder containing an array of references passes
        validation after a round trip"""
        builder = GroupBuilder('my_bar',
                               attributes={'data_type': 'Bar', 'attr1': ['text1', 'text2']},
                               datasets=[DatasetBuilder(name='data', data=['text1', 'text2'],
                                                        attributes={'attr2': [10, ]}),
                                         DatasetBuilder(name='dataInt', data=[], dtype='int')  # <-- Empty int dataset
                                         ])
        self.runBuilderRoundTrip(builder)


class TestValidateSubspec(ValidatorTestBase):
    """When a subtype satisfies a subspec, the validator should also validate
    that the subtype satisfies its spec.
    """

    def getSpecs(self):
        dataset_spec = DatasetSpec('A dataset', data_type_def='Foo')
        sub_dataset_spec = DatasetSpec(
            doc='A subtype of Foo',
            data_type_def='Bar',
            data_type_inc='Foo',
            attributes=[
                AttributeSpec(name='attr1', doc='an example attribute', dtype='text')
            ],
        )
        spec = GroupSpec(
            doc='A group that contains a Foo',
            data_type_def='Baz',
            datasets=[
                DatasetSpec(doc='Child Dataset', data_type_inc='Foo'),
            ])
        return (spec, dataset_spec, sub_dataset_spec)

    def test_validate_subtype(self):
        """Test that when spec A contains dataset B, and C is a subtype of B, using a C builder is valid.
        """
        builder = GroupBuilder(
            name='my_baz',
            attributes={'data_type': 'Baz'},
            datasets=[
                DatasetBuilder(name='bar', attributes={'data_type': 'Bar', 'attr1': 'value'})
            ],
        )
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 0)

    def test_validate_subtype_error(self):
        """Test that when spec A contains dataset B, and C is a subtype of B, using a C builder validates
        against spec C.
        """
        builder = GroupBuilder(
            name='my_baz',
            attributes={'data_type': 'Baz'},
            datasets=[
                DatasetBuilder(name='bar', attributes={'data_type': 'Bar'})
            ],
        )
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 1)
        self.assertValidationError(result[0], MissingError, name='Bar/attr1')


class TestShapeValidation(ValidatorTestBase):
    """Test validation of dataset and attribute shapes, ensuring ShapeError is returned for invalid shapes."""

    def getSpecs(self):
        return (
            GroupSpec(
                doc='A test group with shape constraints',
                data_type_def='ShapeTest',
                datasets=[
                    DatasetSpec(
                        doc='A 1D dataset',
                        name='data_1d',
                        dtype='int',
                        shape=(None,),
                        quantity='?',
                    ),
                    DatasetSpec(
                        doc='A 2D dataset',
                        name='data_2d',
                        dtype='float',
                        shape=(None, None),
                        quantity='?',
                    ),
                    DatasetSpec(
                        doc='A fixed shape dataset',
                        name='data_fixed',
                        dtype='int',
                        shape=(3, 4),
                        quantity='?',
                    ),
                    DatasetSpec(
                        doc='A 1D or 2D dataset',
                        name='data_1d_or_2d',
                        dtype='int',
                        shape=((None,), (None, None)),
                        quantity='?',
                    ),
                    DatasetSpec(
                        doc='A 3D dataset',
                        name='data_3d',
                        dtype='float',
                        shape=(None, None, None),
                        quantity='?',
                    ),
                ],
                attributes=[
                    AttributeSpec(
                        name='attr_1d',
                        doc='A 1D attribute',
                        dtype='int',
                        shape=(None,),
                        required=False,
                    ),
                    AttributeSpec(
                        name='attr_2d',
                        doc='A 2D attribute',
                        dtype='float',
                        shape=(None, None),
                        required=False,
                    ),
                    AttributeSpec(
                        name='attr_fixed',
                        doc='A fixed shape attribute',
                        dtype='int',
                        shape=(2, 3),
                        required=False,
                    ),
                    AttributeSpec(
                        name='attr_1d_or_2d',
                        doc='A wildcard dimension attribute',
                        dtype='int',
                        shape=((None,), (None, None)),
                        required=False,
                    ),
                    AttributeSpec(
                        name='attr_3d',
                        doc='A 3D attribute',
                        dtype='float',
                        shape=(None, None, None),
                        required=False,
                    ),
                ],
            ),
        )

    def test_valid_1d_shape(self):
        """Test that a 1D dataset with correct shape passes validation."""
        builder = GroupBuilder(
            'my_test',
            attributes={
                'data_type': 'ShapeTest',
                'attr_1d': [1, 2, 3],
                'attr_2d': [[1.0, 2.0], [3.0, 4.0]],
                'attr_fixed': [[1, 2, 3], [4, 5, 6]],
                'attr_1d_or_2d': [[1, 2], [3, 4]],
                'attr_3d': [[[1.0, 2.0], [3.0, 4.0]], [[5.0, 6.0], [7.0, 8.0]]],
            },
            datasets=[
                DatasetBuilder('data_1d', [1, 2, 3, 4, 5]),
                DatasetBuilder('data_2d', [[1.0, 2.0], [3.0, 4.0]]),
                DatasetBuilder('data_fixed', [[1, 2, 3, 4], [5, 6, 7, 8], [9, 10, 11, 12]]),
                DatasetBuilder('data_1d_or_2d', [[1, 2], [3, 4]]),
                DatasetBuilder('data_3d', [[[1.0, 2.0], [3.0, 4.0]], [[5.0, 6.0], [7.0, 8.0]]]),
            ]
        )
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 0)

    def test_invalid_1d_dataset_shape(self):
        """Test that a dataset with wrong number of dimensions returns ShapeError."""
        builder = GroupBuilder(
            'my_test',
            attributes={'data_type': 'ShapeTest'},
            datasets=[
                DatasetBuilder('data_1d', [[1, 2], [3, 4]]),  # 2D instead of 1D
            ]
        )
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 1)
        self.assertIsInstance(result[0], ShapeError)
        self.assertIn('data_1d', str(result[0]))

    def test_invalid_2d_dataset_shape(self):
        """Test that a 2D dataset with wrong dimensions returns ShapeError."""
        builder = GroupBuilder(
            'my_test',
            attributes={'data_type': 'ShapeTest'},
            datasets=[
                DatasetBuilder('data_2d', [1.0, 2.0, 3.0]),  # 1D instead of 2D
            ]
        )
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 1)
        self.assertIsInstance(result[0], ShapeError)
        self.assertIn('data_2d', str(result[0]))

    def test_invalid_fixed_shape(self):
        """Test that a dataset with incorrect fixed shape returns ShapeError."""
        builder = GroupBuilder(
            'my_test',
            attributes={'data_type': 'ShapeTest'},
            datasets=[
                DatasetBuilder('data_fixed', [[1, 2, 3], [4, 5, 6]]),  # (2, 3) instead of (3, 4)
            ]
        )
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 1)
        self.assertIsInstance(result[0], ShapeError)
        self.assertIn('data_fixed', str(result[0]))
        self.assertIn('(3, 4)', str(result[0]))
        self.assertIn('(2, 3)', str(result[0]))

    def test_invalid_multi_dimension(self):
        """Test that a dataset with incorrect dimension for a spec that allows multiple number of dimensions
        returns ShapeError."""
        builder = GroupBuilder(
            'my_test',
            attributes={'data_type': 'ShapeTest'},
            datasets=[
                DatasetBuilder('data_1d_or_2d', [[[1, 2], [3, 4]], [[5, 6], [7, 8]]]),  # 3D instead of 1D or 2D
            ]
        )
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 1)
        self.assertIsInstance(result[0], ShapeError)
        self.assertIn('data_1d_or_2d', str(result[0]))
        # Should show wildcard as *
        self.assertIn('(*,) or (*, *)', str(result[0]))
        self.assertIn('(2, 2, 2)', str(result[0]))

    def test_invalid_3d_shape(self):
        """Test that a 3D dataset with wrong dimensions returns ShapeError."""
        builder = GroupBuilder(
            'my_test',
            attributes={'data_type': 'ShapeTest'},
            datasets=[
                DatasetBuilder('data_3d', np.array([[1.0, 2.0], [3.0, 4.0]])),  # 2D instead of 3D
            ]
        )
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 1)
        self.assertIsInstance(result[0], ShapeError)
        self.assertIn('data_3d', str(result[0]))

    def test_invalid_1d_attribute_shape(self):
        """Test that an attribute with incorrect shape returns ShapeError."""
        builder = GroupBuilder(
            'my_test',
            attributes={'data_type': 'ShapeTest', 'attr_1d': [[1, 2], [3, 4]]},  # 2D instead of 1D
        )
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 1)
        self.assertIsInstance(result[0], ShapeError)
        self.assertIn('attr_1d', str(result[0]))

    def test_invalid_2d_attribute_shape(self):
        """Test that a 2D attribute with wrong dimensions returns ShapeError."""
        builder = GroupBuilder(
            'my_test',
            attributes={'data_type': 'ShapeTest', 'attr_2d': [1.0, 2.0, 3.0]},  # 1D instead of 2D
        )
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 1)
        self.assertIsInstance(result[0], ShapeError)
        self.assertIn('attr_2d', str(result[0]))

    def test_invalid_fixed_attribute_shape(self):
        """Test that an attribute with incorrect fixed shape returns ShapeError."""
        builder = GroupBuilder(
            'my_test',
            # (2, 4) instead of (2, 3)
            attributes={'data_type': 'ShapeTest', 'attr_fixed': [[1, 2, 3, 4], [5, 6, 7, 8]]},
        )
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 1)
        self.assertIsInstance(result[0], ShapeError)
        self.assertIn('attr_fixed', str(result[0]))
        self.assertIn('(2, 3)', str(result[0]))
        self.assertIn('(2, 4)', str(result[0]))

    def test_invalid_multi_dimension_attribute(self):
        """Test that an attribute with incorrect dimension for a spec that allows multiple number of dimensions
        returns ShapeError."""
        builder = GroupBuilder(
            'my_test',
            # 3D instead of 1D or 2D
            attributes={'data_type': 'ShapeTest', 'attr_1d_or_2d': [[[1, 2], [3, 4]], [[5, 6], [7, 8]]]},
        )
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 1)
        self.assertIsInstance(result[0], ShapeError)
        self.assertIn('attr_1d_or_2d', str(result[0]))
        # Should show wildcard as *
        self.assertIn('(*,) or (*, *)', str(result[0]))
        self.assertIn('(2, 2, 2)', str(result[0]))

    def test_invalid_3d_attribute_shape(self):
        """Test that a 3D attribute with wrong dimensions returns ShapeError."""
        builder = GroupBuilder(
            'my_test',
            attributes={'data_type': 'ShapeTest', 'attr_3d': np.array([[1.0, 2.0], [3.0, 4.0]])},  # 2D instead of 3D
        )
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 1)
        self.assertIsInstance(result[0], ShapeError)
        self.assertIn('attr_3d', str(result[0]))

    def test_multiple_shape_errors(self):
        """Test that multiple ShapeErrors are returned when multiple datasets have incorrect shapes."""
        builder = GroupBuilder(
            'my_test',
            attributes={'data_type': 'ShapeTest', 'attr_1d': [[1, 2], [3, 4]]},  # Wrong shape
            datasets=[
                DatasetBuilder('data_1d', [[1, 2], [3, 4]]),  # Wrong shape
                DatasetBuilder('data_2d', [1.0, 2.0]),  # Wrong shape
                DatasetBuilder('data_fixed', [[1, 2, 3, 4], [5, 6, 7, 8], [9, 10, 11, 12]]),
            ]
        )
        result = self.vmap.validate(builder)
        # Should have 3 shape errors: attr_1d, data_1d, data_2d
        self.assertEqual(len(result), 3)
        self.assertTrue(all(isinstance(e, ShapeError) for e in result))

    def test_scalar_instead_of_array(self):
        """Test that providing a scalar where an array is expected returns ExpectedArrayError, not ShapeError."""
        builder = GroupBuilder(
            'my_test',
            attributes={'data_type': 'ShapeTest', 'attr_1d': 42},  # Scalar instead of array
            datasets=[
                DatasetBuilder('data_1d', [1, 2, 3, 4, 5]),
                DatasetBuilder('data_2d', [[1.0, 2.0], [3.0, 4.0]]),
                DatasetBuilder('data_fixed', [[1, 2, 3, 4], [5, 6, 7, 8], [9, 10, 11, 12]]),
                DatasetBuilder('data_wildcard', [[1, 2, 3, 4, 5], [6, 7, 8, 9, 10]]),
            ]
        )
        result = self.vmap.validate(builder)
        self.assertEqual(len(result), 1)
        # Should be ExpectedArrayError, not ShapeError
        self.assertIsInstance(result[0], ExpectedArrayError)
        self.assertNotIsInstance(result[0], ShapeError)


class TestVlenStringData(ValidatorTestBase):
    """
    Test validation of variable length string data across backends.

    HDF5 datasets and Zarr arrays store variable-length strings differently.
    Validation of HDF5 vlen string datasets uses the data.dtype.metadata['vlen'] field and
    validation of Zarr arrays uses the data.dtype.kind field from the object dtype.
    """

    def getSpecs(self):
        # spec with 'bytes' (ASCII) dtype requirement
        foo = GroupSpec('A test group specification with a data type',
                        data_type_def='Foo',
                        datasets=[DatasetSpec('an example dataset', 'bytes', name='data', shape=(None,))],
                        attributes=[AttributeSpec('attr1', 'an example attribute', 'text')])
        # spec with 'text' dtype requirement
        bar = GroupSpec('A test group specification with a data type',
                        data_type_def='Bar',
                        datasets=[DatasetSpec('an example dataset', 'text', name='data', shape=(None,))],
                        attributes=[AttributeSpec('attr1', 'an example string attribute', 'text')])

        return (foo, bar)

    @skipIf(not ZARR_INSTALLED, "Zarr is not installed")
    def test_object_dtype_array_utf(self):
        """Test that validator can determine dtype for non-empty zarr.Array with object dtype"""
        import zarr
        from zarr.dtype import VariableLengthUTF8

        # Create a zarr array with object dtype containing strings
        zarr_array = zarr.array(['string1', 'string2', 'string3'], dtype=VariableLengthUTF8())
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': 'a string attribute'},
                                   datasets=[DatasetBuilder('data', zarr_array)])
        results = self.vmap.validate(bar_builder)

        # Should pass validation - object array with strings should be detected as 'utf' type
        self.assertEqual(len(results), 0)

    @skipIf(not ZARR_INSTALLED, "Zarr is not installed")
    def test_object_dtype_array_ascii_bytes(self):
        """Test that validator can determine dtype for zarr.Array with object dtype containing ASCII bytes"""
        import zarr
        from zarr.dtype import VariableLengthBytes

        # Create a zarr array with object dtype containing bytes (ASCII strings)
        zarr_array = zarr.array(np.array(['string1', 'string2'], dtype=bytes).astype(object),
                                dtype=VariableLengthBytes())
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': 'a string attribute'},
                                   datasets=[DatasetBuilder('data', zarr_array)])
        results = self.vmap.validate(bar_builder)
        # Should pass validation - object array with bytes should be detected as 'ascii' type
        self.assertEqual(len(results), 0)

    @skipIf(not ZARR_INSTALLED, "Zarr is not installed")
    def test_empty_object_dtype_array(self):
        """Test that validator can determine dtype for empty zarr.Array with object dtype"""
        import zarr
        from zarr.dtype import VariableLengthUTF8

        # Create an empty zarr array with object dtype
        empty_zarr_array = zarr.array([], dtype=VariableLengthUTF8())
        bar_builder = GroupBuilder('my_bar',
                                   attributes={'data_type': 'Bar', 'attr1': 'a string attribute'},
                                   datasets=[DatasetBuilder('data', empty_zarr_array)])
        results = self.vmap.validate(bar_builder)
        # Should pass validation - empty object array defaults to 'utf' type
        self.assertEqual(len(results), 0)

    @skipIf(not ZARR_INSTALLED, "Zarr is not installed")
    def test_utf8_for_ascii_zarr(self):
        """Test that validator does not allow UTF-8 data where ASCII is specified for zarr object dtype arrays"""
        import zarr
        from zarr.dtype import VariableLengthUTF8

        # Create a zarr array with UTF-8 strings
        zarr_array = zarr.array(['string1', 'string2', 'string3'], dtype=VariableLengthUTF8())
        bar_builder = GroupBuilder('my_foo',
                                   attributes={'data_type': 'Foo', 'attr1': 'a string attribute'},
                                   datasets=[DatasetBuilder('data', zarr_array)])
        results = self.vmap.validate(bar_builder)

        # Should fail validation - UTF-8 strings should not be allowed where bytes/ASCII is specified
        self.assertEqual(len(results), 1)
        self.assertIsInstance(results[0], DtypeError)
        self.assertEqual("Foo/data (my_foo/data): incorrect type - expected 'bytes', got 'utf'", str(results[0]))

    def test_utf8_for_ascii_hdf5(self):
        """Test that validator does not allow UTF-8 data where ASCII is specified for HDF5 vlen strings"""
        # Create hdf5 dataset with UTF-8 string data
        # convert to StrDataset because data read directly from f.create_dataset will be bytes
        f = h5py.File(name='test_string_dtype_validation.h5', mode='w', driver='core', backing_store=False)
        dset = StrDataset(f.create_dataset('data', data=['string1', 'string2', 'string3']), encoding='utf8')
        foo_builder = GroupBuilder('my_foo',
                               attributes={'data_type': 'Foo', 'attr1': 'a string attribute'},
                               datasets=[DatasetBuilder('data', dset)])
        results = self.vmap.validate(foo_builder)

        # Should fail validation - UTF-8 strings should not be allowed where bytes/ASCII is specified
        self.assertEqual(len(results), 1)
        self.assertIsInstance(results[0], DtypeError)
        self.assertEqual("Foo/data (my_foo/data): incorrect type - expected 'bytes', got 'utf'", str(results[0]))

    @skipIf(not STRINGDTYPE_READ, "Reading a dataset as StringDType requires numpy 2.0+ and h5py 3.14+")
    def test_stringdtype_array_utf(self):
        """Test that the dtype of a lazy dataset holding numpy variable-length strings is detected as 'utf'.

        A zarr v3 array of strings reports this dtype, as does an h5py dataset viewed with astype.
        """
        f = h5py.File(name='test_stringdtype_validation.h5', mode='w', driver='core', backing_store=False)
        dset = f.create_dataset('data', data=['string1', 'string2', 'string3']).astype(np.dtypes.StringDType())
        self.assertEqual(dset.dtype.kind, 'T')
        self.assertEqual(get_type(dset), ('utf', None))

    def test_dataset_reference_type_validation_hierarchy_success(self):
        """Test that subtype references are accepted via type hierarchy."""

        foo_spec = DatasetSpec(
            doc='dataset with ref',
            dtype=RefSpec('Bar', 'object'),
            data_type_def='Foo',
            shape=None
        )

        bar_spec = DatasetSpec(
            doc='base dataset',
            data_type_def='Bar',
            dtype='int',
            shape=None
        )

        subbar_spec = DatasetSpec(
            doc='subtype dataset',
            data_type_def='SubBar',
            data_type_inc='Bar',
            dtype='int',
            shape=None
        )

        catalog = SpecCatalog()
        for spec in [foo_spec, bar_spec, subbar_spec]:
            catalog.register_spec(spec, 'test.yaml')

        namespace = SpecNamespace(
            'test ns', 'test_ns',
            [{'source': 'test.yaml'}],
            version='0.1.0',
            catalog=catalog
        )

        vmap = ValidatorMap(namespace)

        subbar = DatasetBuilder('subbar', 5, attributes={'data_type': 'SubBar'})
        foo = DatasetBuilder('foo', ReferenceBuilder(subbar), attributes={'data_type': 'Foo'})

        errors = vmap.validate(foo)

        assert len(errors) == 0

    def test_dataset_reference_type_validation_failure(self):
        foo_spec = DatasetSpec(
            doc='dataset with ref',
            dtype=RefSpec('Bar', 'object'),
            data_type_def='Foo',
            shape=None
        )

        bar_spec = DatasetSpec(
            doc='correct dataset',
            data_type_def='Bar',
            dtype='int',
            shape=None
        )

        baz_spec = DatasetSpec(
            doc='wrong dataset',
            data_type_def='Baz',
            dtype='int',
            shape=None
        )

        catalog = SpecCatalog()
        for spec in [foo_spec, bar_spec, baz_spec]:
            catalog.register_spec(spec, 'test.yaml')

        namespace = SpecNamespace(
            'test ns', 'test_ns',
            [{'source': 'test.yaml'}],
            version='0.1.0',
            catalog=catalog
        )

        vmap = ValidatorMap(namespace)

        baz = DatasetBuilder('baz', 5, attributes={'data_type': 'Baz'})
        foo = DatasetBuilder('foo', ReferenceBuilder(baz), attributes={'data_type': 'Foo'})

        errors = vmap.validate(foo)

        assert len(errors) == 1
        assert isinstance(errors[0], IncorrectDataType)

    def test_dataset_reference_list_mixed(self):
        foo_spec = DatasetSpec(
            doc='dataset with ref',
            dtype=RefSpec('Bar', 'object'),
            data_type_def='Foo'
        )

        bar_spec = DatasetSpec(
            doc='correct dataset',
            data_type_def='Bar',
            dtype='int'
        )

        baz_spec = DatasetSpec(
            doc='wrong dataset',
            data_type_def='Baz',
            dtype='int'
        )

        catalog = SpecCatalog()
        for spec in [foo_spec, bar_spec, baz_spec]:
            catalog.register_spec(spec, 'test.yaml')

        namespace = SpecNamespace(
            'test ns', 'test_ns',
            [{'source': 'test.yaml'}],
            version='0.1.0',
            catalog=catalog
        )

        vmap = ValidatorMap(namespace)

        bar = DatasetBuilder('bar', 5, attributes={'data_type': 'Bar'})
        baz = DatasetBuilder('baz', 5, attributes={'data_type': 'Baz'})

        foo = DatasetBuilder(
            'foo',
            [
                ReferenceBuilder(bar),
                ReferenceBuilder(baz)
            ],
            attributes={'data_type': 'Foo'}
        )

        errors = vmap.validate(foo)

        assert len(errors) == 1


class TestISODateTimeTimezone(ValidatorTestBase):
    """Test that isodatetime specs for both Datasets and Attributes require timezone information."""

    def getSpecs(self):
        return (
            GroupSpec(
                doc='Test group for isodatetime',
                data_type_def='DateTimeTest',
                datasets=[
                    DatasetSpec(name='dt', doc='dataset', dtype='isodatetime', quantity='?')
                ],
                attributes=[
                    AttributeSpec(name='at', doc='attribute', dtype='isodatetime', required=False)
                ]
            ),
        )

    def check_iso(self, data, is_attr=False):
        """Helper to build the group and run validation for either attribute or dataset."""
        if is_attr:
            builder = GroupBuilder(
                name='test_group',
                attributes={'data_type': 'DateTimeTest', 'at': data}
            )
        else:
            builder = GroupBuilder(
                name='test_group',
                attributes={'data_type': 'DateTimeTest'},
                datasets=[DatasetBuilder(name='dt', data=data)]
            )
        return self.vmap.validate(builder)

    def test_isodatetime_with_timezone(self):
        for is_attr in [True, False]:
            with self.subTest(is_attr=is_attr):
                result = self.check_iso('2026-02-12T10:30:00+02:00', is_attr=is_attr)
                self.assertEqual(len(result), 0)

    def test_isodatetime_without_timezone(self):
        for is_attr in [True, False]:
            with self.subTest(is_attr=is_attr):
                result = self.check_iso('2026-02-12T10:30:00', is_attr=is_attr)

                self.assertEqual(len(result), 1)
                self.assertIsInstance(result[0], Error)
                self.assertTrue(any("timezone" in str(e).lower() for e in result))

    def test_isodatetime_array_mixed_timezone(self):
        data = ['2026-02-12T10:30:00+02:00', '2026-02-12T12:00:00']
        for is_attr in [True, False]:
            with self.subTest(is_attr=is_attr):
                result = self.check_iso(data, is_attr=is_attr)
                self.assertEqual(len(result), 1)
                self.assertIsInstance(result[0], Error)

    def test_isodatetime_array_all_without_timezone(self):
        data = ['2026-02-12T10:30:00', '2026-02-12T12:00:00']
        for is_attr in [True, False]:
            with self.subTest(is_attr=is_attr):
                result = self.check_iso(data, is_attr=is_attr)
                self.assertIsInstance(result[0], Error)
                self.assertTrue(any("timezone" in str(e).lower() for e in result))

    def test_isodatetime_array_all_with_timezone(self):
        data = ['2026-02-12T10:30:00+02:00', '2026-02-12T12:00:00+02:00']
        for is_attr in [True, False]:
            with self.subTest(is_attr=is_attr):
                result = self.check_iso(data, is_attr=is_attr)
                self.assertEqual(len(result), 0)

    def test_dataset_isodatetime_with_datetime_objects(self):
        # NOTE: In practice, builders should never contain isodatetime objects,
        # but we test this just in case.
        data = [datetime(2026, 2, 12, 10, 30), datetime(2026, 2, 12, 12, 0)]
        for is_attr in [True, False]:
            with self.subTest(is_attr=is_attr):
                result = self.check_iso(data, is_attr=is_attr)
                self.assertEqual(len(result), 0)

    def test_isodatetime_empty_array(self):
        for is_attr in [True, False]:
            with self.subTest(is_attr=is_attr):
                result = self.check_iso([], is_attr=is_attr)
                self.assertEqual(len(result), 0)

    def test_isodatetime_numpy_array(self):
        data = np.array(['2026-02-12T10:30:00+02:00', '2026-02-12T12:00:00+02:00'])
        for is_attr in [True, False]:
            with self.subTest(is_attr=is_attr):
                result = self.check_iso(data, is_attr=is_attr)
                self.assertEqual(len(result), 0)

    def test_isodatetime_numpy_array_mixed_timezone(self):
         data = np.array(['2026-02-12T10:30:00+02:00', '2026-02-12T12:00:00'])
         for is_attr in [True, False]:
             with self.subTest(is_attr=is_attr):
                 result = self.check_iso(data, is_attr=is_attr)
                 self.assertEqual(len(result), 1)
                 self.assertIsInstance(result[0], Error)

    def test_dataset_isodatetime_numpy_array_with_datetime_objects(self):
        # NOTE: In practice, builders should never contain isodatetime objects,
        # but we test this just in case.
        data = np.array([datetime(2026, 2, 12, 10, 30), datetime(2026, 2, 12, 12, 0)])
        for is_attr in [True, False]:
            with self.subTest(is_attr=is_attr):
                result = self.check_iso(data, is_attr=is_attr)
                self.assertEqual(len(result), 0)

    def test_isodatetime_numpy_scalar_without_timezone(self):
        data = np.array('2026-02-12T10:30:00')
        for is_attr in [True, False]:
            with self.subTest(is_attr=is_attr):
                result = self.check_iso(data, is_attr=is_attr)
                self.assertEqual(len(result), 1)
                self.assertIsInstance(result[0], Error)
                self.assertTrue("timezone" in str(result[0]).lower())

    def test_isodatetime_numpy_single_element(self):
        """Specifically hits the 'len(data) == 1' and 'data.item()' branch."""
        data = np.array(['2026-02-12T10:30:00+02:00'])
        for is_attr in [True, False]:
            with self.subTest(is_attr=is_attr):
                result = self.check_iso(data, is_attr=is_attr)
                self.assertEqual(len(result), 0)

    def test_isodatetime_timezone_z_suffix(self):
        """Covers the 'endswith("Z")' True branch."""
        for is_attr in [True, False]:
            with self.subTest(is_attr=is_attr):
                result = self.check_iso('2026-02-12T10:30:00Z', is_attr=is_attr)
                self.assertEqual(len(result), 0)

    def test_isodatetime_no_time_component_fails(self):
        """Covers the '"T" not in s' branch."""
        for is_attr in [True, False]:
            with self.subTest(is_attr=is_attr):
                result = self.check_iso('2026-02-12', is_attr=is_attr)
                # This confirms it fails because it lacks the 'T' and timezone
                self.assertEqual(len(result), 1)
                self.assertIsInstance(result[0], Error)


class TestValidationResult(ValidatorTestBase):
    """Tests for the ValidationResult returned by ValidatorMap.validate.

    The cases here follow how validation results are consumed:
    - Testing the result for truth and iterating it
    - Taking its length and indexing into it
    - Accumulating results for several namespaces into one list with ``+=``
    - Reading name, reason, and location off each item
    - Comparing a clean result against ``[]``
    """

    def getSpecs(self):
        ret = GroupSpec('A test group specification with a data type',
                        data_type_def='Bar',
                        datasets=[DatasetSpec('an example dataset', 'int', name='data',
                                              attributes=[AttributeSpec(
                                                  'attr2', 'an example integer attribute', 'int')])],
                        attributes=[AttributeSpec('attr1', 'an example string attribute', 'text')])
        return (ret,)

    def valid_builder(self):
        return GroupBuilder('my_bar',
                            attributes={'data_type': 'Bar', 'attr1': 'a string attribute'},
                            datasets=[DatasetBuilder('data', 100, attributes={'attr2': 10})])

    def invalid_builder(self):
        """A builder that is missing both the 'attr1' attribute and the 'data' dataset"""
        return GroupBuilder('my_bar', attributes={'data_type': 'Bar'})

    def test_clean_result_is_falsy_and_equal_to_empty_list(self):
        result = self.vmap.validate(self.valid_builder())
        self.assertIsInstance(result, ValidationResult)
        self.assertFalse(result)
        self.assertEqual(len(result), 0)
        self.assertEqual(result, [])
        self.assertEqual([], result)
        self.assertEqual(result.warnings, [])

    def test_result_with_errors_is_truthy_and_equal_to_a_list_of_those_errors(self):
        result = self.vmap.validate(self.invalid_builder())
        self.assertTrue(result)
        self.assertNotEqual(result, [])
        self.assertEqual(len(result), 2)
        self.assertEqual(result, [MissingError(name='Bar/attr1', location='my_bar'),
                                  MissingError(name='Bar/data', location='my_bar')])

    def test_result_supports_indexing_and_iteration(self):
        result = self.vmap.validate(self.invalid_builder())
        self.assertValidationError(result[0], MissingError, name='Bar/attr1')
        self.assertValidationError(result[1], MissingError, name='Bar/data')
        self.assertEqual([(issue.name, issue.reason, issue.location) for issue in result],
                         [('Bar/attr1', 'argument missing', 'my_bar'),
                          ('Bar/data', 'argument missing', 'my_bar')])

    def test_results_accumulate_into_a_list(self):
        accumulated = []
        accumulated += self.vmap.validate(self.invalid_builder())
        accumulated += self.vmap.validate(self.valid_builder())
        self.assertEqual([str(issue) for issue in accumulated],
                         ['Bar/attr1 (my_bar): argument missing', 'Bar/data (my_bar): argument missing'])

    def test_warnings_are_reported_separately_from_errors(self):
        error = Error(name='Bar/attr1', reason='argument missing', location='my_bar')
        warning = ValidationWarning(name='Bar/attr9', reason='unrecognized attribute', location='my_bar')
        validator = self.vmap.get_validator('Bar')
        with mock.patch.object(validator, 'validate', return_value=[error, warning]):
            result = self.vmap.validate(self.invalid_builder())
        self.assertEqual(result.errors, [error])
        self.assertEqual(result.warnings, [warning])

    def test_a_result_with_only_warnings_is_falsy(self):
        warning = ValidationWarning(name='Bar/attr9', reason='unrecognized attribute', location='my_bar')
        validator = self.vmap.get_validator('Bar')
        with mock.patch.object(validator, 'validate', return_value=[warning]):
            result = self.vmap.validate(self.valid_builder())
        self.assertFalse(result)
        self.assertEqual(result, [])
        self.assertEqual(result.warnings, [warning])

    def test_error_and_warning_with_same_attributes_are_not_equal(self):
        """Test that an Error and a ValidationWarning with the same name, reason, and location are not equal. """
        error = Error(name="TestIssue", reason="Same issue", location="root")
        warning = ValidationWarning(name="TestIssue", reason="Same issue", location="root")

        self.assertNotEqual(error, warning)

    def test_warning_survives_deduplication_against_a_matching_error(self):
        """Test that GroupValidator dedup keeps a warning whose text matches that of an error."""
        error = Error(name="TestIssue", reason="Same issue", location="root")
        warning = ValidationWarning(name="TestIssue", reason="Same issue", location="root")

        self.assertEqual(GroupValidator._remove_duplicates([error, warning]), [error, warning])
