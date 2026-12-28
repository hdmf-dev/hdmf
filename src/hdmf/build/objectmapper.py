import datetime
import logging
import re
import warnings
from collections import OrderedDict
from copy import copy

import numpy as np

from .builders import DatasetBuilder, GroupBuilder, LinkBuilder, Builder, ReferenceBuilder, BaseBuilder
from .errors import (BuildError, OrphanContainerBuildError, ReferenceTargetNotBuiltError, ContainerConfigurationError,
                     ConstructError)
from .manager import Proxy, BuildManager

from .warnings import (MissingRequiredBuildWarning, DtypeConversionWarning, IncorrectQuantityBuildWarning,
                       IncorrectDatasetShapeBuildWarning)
from hdmf.backends.hdf5.h5_utils import H5DataIO

from ..container import AbstractContainer, Data
from ..term_set import TermSetWrapper
from ..data_utils import DataIO, AbstractDataChunkIterator
from ..utils import _is_collection, _get_length, _unwrap_scalar
from ..query import ReferenceResolver
from ..spec import Spec, AttributeSpec, DatasetSpec, GroupSpec, LinkSpec, RefSpec
from ..spec.spec import BaseStorageSpec
from ..utils import docval, getargs, ExtenderMeta, get_docval, get_data_shape, is_array_like, is_zarr_array, StrDataset


_const_arg = '__constructor_arg'


@docval({'name': 'name', 'type': str, 'doc': 'the name of the constructor argument'},
        is_method=False)
def _constructor_arg(**kwargs):
    '''Decorator to override the default mapping scheme for a given constructor argument.

    Decorate ObjectMapper methods with this function when extending ObjectMapper to override the default
    scheme for mapping between AbstractContainer and Builder objects. The decorated method should accept as its
    first argument the Builder object that is being mapped. The method should return the value to be passed
    to the target AbstractContainer class constructor argument given by *name*.
    '''
    name = getargs('name', kwargs)

    def _dec(func):
        setattr(func, _const_arg, name)
        return func

    return _dec


_obj_attr = '__object_attr'


@docval({'name': 'name', 'type': str, 'doc': 'the name of the constructor argument'},
        is_method=False)
def _object_attr(**kwargs):
    '''Decorator to override the default mapping scheme for a given object attribute.

    Decorate ObjectMapper methods with this function when extending ObjectMapper to override the default
    scheme for mapping between AbstractContainer and Builder objects. The decorated method should accept as its
    first argument the AbstractContainer object that is being mapped. The method should return the child Builder
    object (or scalar if the object attribute corresponds to an AttributeSpec) that represents the
    attribute given by *name*.
    '''
    name = getargs('name', kwargs)

    def _dec(func):
        setattr(func, _obj_attr, name)
        return func

    return _dec


def _unicode(s):
    """
    A helper function for converting to Unicode
    """
    if isinstance(s, str):
        return s
    elif isinstance(s, bytes):
        return s.decode('utf-8')
    else:
        raise ValueError("Expected unicode or ascii string, got %s" % type(s))


def _ascii(s):
    """
    A helper function for converting to ASCII
    """
    if isinstance(s, str):
        return s.encode('ascii', 'backslashreplace')
    elif isinstance(s, bytes):
        return s
    else:
        raise ValueError("Expected unicode or ascii string, got %s" % type(s))


def _isoformat(s):
    """Convert datetime/date/str to ASCII-encoded ISO 8601 bytes; pass through bytes unchanged.

    Strings are encoded with strict ASCII (no error handler) since ISO 8601 values are
    always ASCII. Non-ASCII input raises UnicodeEncodeError, in contrast to ``_ascii`` which
    uses ``'backslashreplace'`` to preserve general string content.
    """
    if isinstance(s, (datetime.datetime, datetime.date)):
        return s.isoformat().encode('ascii')
    if isinstance(s, str):
        return s.encode('ascii')
    if isinstance(s, bytes):
        return s
    raise ValueError("Expected datetime, date, str, or bytes, got %s" % type(s))


def _parse_isoformat(value: str | bytes | datetime.datetime | datetime.date):
    """Parse an ISO 8601 str/bytes back into a datetime or date.

    Returns a datetime if the string carries a time component (contains 'T' or a space),
    otherwise a date. Non-str/bytes inputs pass through unchanged so the helper is
    idempotent when a value has already been parsed.

    :param value: the value to parse. ASCII-encoded bytes are decoded first; str values are
        parsed via ``datetime.fromisoformat`` or ``date.fromisoformat``; anything else
        (e.g., a ``datetime``/``date`` already produced by an earlier call) is returned as-is.
        A trailing ``Z``/``z`` (UTC) designator is normalized to ``+00:00`` before parsing so
        that ``Z``-terminated timestamps are readable on Python < 3.11 as well.
    :return: a ``datetime.datetime`` or ``datetime.date`` for parseable str/bytes input; the
        unchanged ``value`` otherwise.
    """
    if isinstance(value, bytes):
        value = value.decode('ascii')
    if not isinstance(value, str):
        return value
    if 'T' in value or ' ' in value:
        # datetime.fromisoformat did not accept the 'Z' (UTC) designator until Python 3.11;
        # normalize a trailing 'Z'/'z' to the equivalent '+00:00' offset (the form hdmf's own
        # _isoformat writer emits) so timestamps written by other tools parse on every
        # supported Python version. See issue #1524.
        if value.endswith(('Z', 'z')):
            value = value[:-1] + '+00:00'
        return datetime.datetime.fromisoformat(value)
    return datetime.date.fromisoformat(value)


class ObjectMapper(metaclass=ExtenderMeta):
    '''A class for mapping between Spec objects and AbstractContainer attributes

    '''

    # mapping from spec dtypes to numpy dtypes or functions for conversion of values to spec dtypes
    # make sure keys are consistent between hdmf.spec.spec.DtypeHelper.primary_dtype_synonyms,
    # hdmf.build.objectmapper.ObjectMapper.__dtypes, hdmf.build.manager.TypeMap._spec_dtype_map,
    # hdmf.validate.validator.__allowable, and backend dtype maps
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
        "uint": np.uint32,
        "uint64": np.uint64,
        "uint32": np.uint32,
        "uint16": np.uint16,
        "uint8": np.uint8,
        "bool": np.bool_,
        "text": _unicode,
        "utf": _unicode,
        "utf8": _unicode,
        "utf-8": _unicode,
        "ascii": _ascii,
        "bytes": _ascii,
        "isodatetime": _isoformat,
        "datetime": _isoformat,
    }

    __no_convert = set()

    @classmethod
    def __resolve_numeric_dtype(cls, given, specified):
        """
        Determine the dtype to use from the dtype of the given value and the specified dtype.
        This amounts to determining the greater precision of the two arguments, but also
        checks to make sure the same base dtype is being used. A warning is raised if the
        base type of the specified dtype differs from the base type of the given dtype and
        a conversion will result (e.g., float32 -> uint32).
        """
        g = np.dtype(given)
        s = np.dtype(specified)
        if g == s:
            return s.type, None
        if g.itemsize <= s.itemsize:  # given type has precision < precision of specified type
            # note: this allows float32 -> int32, bool -> int8, int16 -> uint16 which may involve buffer overflows,
            # truncated values, and other unexpected consequences.
            warning_msg = ('Value with data type %s is being converted to data type %s as specified.'
                           % (g.name, s.name))
            return s.type, warning_msg
        elif g.name[:3] == s.name[:3]:
            return g.type, None  # same base type, use higher-precision given type
        else:
            if np.issubdtype(s, np.unsignedinteger):
                # e.g.: given int64 and spec uint32, return uint64. given float32 and spec uint8, return uint32.
                ret_type = np.dtype('uint' + str(int(g.itemsize * 8)))
                warning_msg = ('Value with data type %s is being converted to data type %s (min specification: %s).'
                               % (g.name, ret_type.name, s.name))
                return ret_type.type, warning_msg
            if np.issubdtype(s, np.floating):
                # e.g.: given int64 and spec float32, return float64. given uint64 and spec float32, return float32.
                ret_type = np.dtype('float' + str(max(int(g.itemsize * 8), 32)))
                warning_msg = ('Value with data type %s is being converted to data type %s (min specification: %s).'
                               % (g.name, ret_type.name, s.name))
                return ret_type.type, warning_msg
            if np.issubdtype(s, np.integer):
                # e.g.: given float64 and spec int8, return int64. given uint32 and spec int8, return int32.
                ret_type = np.dtype('int' + str(int(g.itemsize * 8)))
                warning_msg = ('Value with data type %s is being converted to data type %s (min specification: %s).'
                               % (g.name, ret_type.name, s.name))
                return ret_type.type, warning_msg
            if s.type is np.bool_:
                msg = "expected %s, received %s - must supply %s" % (s.name, g.name, s.name)
                raise ValueError(msg)
            # all numeric types in __dtypes should be caught by the above
            raise ValueError('Unsupported conversion to specification data type: %s' % s.name)

    @classmethod
    def no_convert(cls, obj_type):
        """
        Specify an object type that ObjectMappers should not convert.
        """
        cls.__no_convert.add(obj_type)

    @classmethod
    def convert_dtype(cls, spec, value) -> tuple:  # noqa: C901
        """
        Convert values to the specified dtype. For example, if a literal int
        is passed in to a field that is specified as a unsigned integer, this function
        will convert the Python int to a numpy unsigned int.

        :param spec: The DatasetSpec or AttributeSpec to which this value is being applied
        :param value: The value being converted to the spec dtype

        :return: The function returns a tuple consisting of 1) the value, and 2) the data type.
                 The value is returned as the function may convert the input value to comply
                 with the dtype specified in the schema.
        """
        # Disallow structured arrays (compound dtypes) if the spec has no dtype
        if spec.dtype is None:
            if isinstance(value, np.ndarray) and value.dtype.fields is not None:
                """
                value.dtype.fields is not None will check to see if the array
                has a compound dtype. Using a compound data type
                without defining an extension is currently not supported.
                """
                raise ValueError(
                    f"Spec '{spec.name}' received a structured/compound dtype, "
                    f"but no dtype was specified in the spec. "
                    f"Structured dtypes must be explicitly defined in the schema or a extension."
                )
        ret, ret_dtype = cls.__check_edgecases(spec, value)
        if ret is not None or ret_dtype is not None:
            return ret, ret_dtype
        # spec.dtype is a string, spec_dtype_type is a type or the conversion helper functions _unicode or _ascii
        spec_dtype_type = cls.__dtypes[spec.dtype]
        warning_msg = None
        # Numpy Array or Zarr array
        # NOTE: Numpy < 2.0 has only fixed-length strings.
        # Numpy 2.0 introduces variable-length strings (dtype=np.dtypes.StringDType(), kind 'T').
        # For a text spec, a numpy array of kind 'T' is returned unchanged as utf8. For an ascii or isodatetime
        # spec, it is encoded to fixed-length ascii bytes, which raises UnicodeEncodeError on a non-ASCII character.
        if is_zarr_array(value):
            if spec_dtype_type is _unicode:
                # Zarr stores strings as variable-length object (Zarr v2) or StringDType (Zarr v3) arrays,
                # so the array is returned unconverted
                ret = value
                ret_dtype = "utf8"
            elif spec_dtype_type in (_ascii, _isoformat):
                # Zarr stores strings as variable-length object (Zarr v2) or StringDType (Zarr v3) arrays,
                # so the array is returned unconverted
                ret = value
                ret_dtype = "ascii"
            else:
                dtype_func, warning_msg = cls.__resolve_numeric_dtype(value.dtype, spec_dtype_type)
                if value.dtype == dtype_func:
                    ret = value
                else:
                    ret = value.astype(dtype_func)
                ret_dtype = ret.dtype.type
        elif isinstance(value, (np.ndarray, StrDataset)):
            if spec_dtype_type is _unicode:
                if isinstance(value, StrDataset) or value.dtype.kind == 'T':
                    ret = value
                else:
                    ret = value.astype('U')
                ret_dtype = "utf8"
            elif spec_dtype_type is _isoformat:
                if value.dtype.kind == 'O':
                    # Apply _isoformat elementwise so datetime/date objects use the ISO 8601
                    # 'T' separator. numpy's astype('S') would fall back to str(dt), which
                    # produces a space-separated form.
                    flat = np.array([_isoformat(v) for v in value.ravel()], dtype='S')
                    ret = flat.reshape(value.shape)
                elif value.dtype.kind == 'T':
                    ret = np.char.encode(value, 'ascii')
                else:
                    ret = value.astype('S')
                ret_dtype = "ascii"
            elif spec_dtype_type is _ascii:
                if value.dtype.kind == 'T':
                    ret = np.char.encode(value, 'ascii')
                else:
                    ret = value.astype('S')
                ret_dtype = "ascii"
            else:
                dtype_func, warning_msg = cls.__resolve_numeric_dtype(value.dtype, spec_dtype_type)
                if value.dtype == dtype_func:
                    ret = value
                else:
                    ret = value.astype(dtype_func)
                ret_dtype = ret.dtype.type
        # Tuple or list
        elif isinstance(value, (tuple, list)):
            if len(value) == 0:
                if spec_dtype_type is _unicode:
                    ret_dtype = 'utf8'
                elif spec_dtype_type in (_ascii, _isoformat):
                    ret_dtype = 'ascii'
                else:
                    ret_dtype = spec_dtype_type
                return value, ret_dtype
            ret = list()
            for elem in value:
                tmp, tmp_dtype = cls.convert_dtype(spec, elem)
                ret.append(tmp)
            ret = type(value)(ret)
            ret_dtype = tmp_dtype
        # Any DataChunkIterator
        elif isinstance(value, AbstractDataChunkIterator):
            ret = value
            if spec_dtype_type is _unicode:
                ret_dtype = "utf8"
            elif spec_dtype_type in (_ascii, _isoformat):
                ret_dtype = "ascii"
            else:
                ret_dtype, warning_msg = cls.__resolve_numeric_dtype(value.dtype, spec_dtype_type)
        else:
            if spec_dtype_type in (_unicode, _ascii, _isoformat):
                ret_dtype = 'ascii'
                if spec_dtype_type is _unicode:
                    ret_dtype = 'utf8'
                ret = spec_dtype_type(value)
            else:
                dtype_func, warning_msg = cls.__resolve_numeric_dtype(type(value), spec_dtype_type)
                ret = dtype_func(value)
                ret_dtype = type(ret)
        if warning_msg:
            full_warning_msg = "Spec '%s': %s" % (spec.path, warning_msg)
            warnings.warn(full_warning_msg, DtypeConversionWarning)
        return ret, ret_dtype

    @classmethod
    def __check_convert_numeric(cls, value_type):
        # dtype 'numeric' allows only ints, floats, and uints
        value_dtype = np.dtype(value_type)
        if not (np.issubdtype(value_dtype, np.unsignedinteger) or
                np.issubdtype(value_dtype, np.floating) or
                np.issubdtype(value_dtype, np.integer)):
            raise ValueError("Cannot convert from %s to 'numeric' specification dtype." % value_type)

    @classmethod
    def __check_for_complex_numbers(cls, value):
        """
        Check if a value contains complex numbers and raise a ValueError if found.
        """
        if isinstance(value, complex):
            raise ValueError("Complex numbers are not supported")

        # Check numpy array
        if isinstance(value, np.ndarray) and np.issubdtype(value.dtype, np.complexfloating):
            raise ValueError("Complex numbers are not supported")

        # Check list/tuple elements
        if isinstance(value, (list, tuple)):
            for item in value:
                cls.__check_for_complex_numbers(item)

    @classmethod
    def __sequence_items(cls, values):
        for item in values:
            if isinstance(item, (list, tuple)):
                yield from cls.__sequence_items(item)
            else:
                yield item

    @classmethod
    def __sequence_integers(cls, values, bits=0):
        """Yield integers that may not fit the target precision, without reading datasets."""
        limit = 1 << bits
        for item in cls.__sequence_items(values):
            if isinstance(item, (int, np.integer)):
                yield int(item)
            elif is_array_like(item) and item.dtype.kind in 'iu':
                if np.iinfo(item.dtype).bits <= bits:
                    continue
                if not isinstance(item, np.ndarray) or isinstance(item, np.memmap):
                    raise ValueError("Cannot verify integer precision without reading array data. "
                                     "Please specify a common dtype.")
                if not item.size or (bits and int(item.min()) >= -limit and int(item.max()) <= limit):
                    continue
                yield from map(int, item.flat)

    @classmethod
    def __infer_sequence_dtype(cls, spec, values):
        """Promote mixed numeric types without stacking a list of arrays in memory."""
        types = set(map(type, values))
        if not all(issubclass(t, (int, float, str, bytes, np.generic)) for t in types):
            types = {item.dtype.type if is_array_like(item) else type(item)
                     for item in cls.__sequence_items(values)}
        if len(types) < 2:
            return cls.__check_edgecases(spec, values[0])[1]
        kinds = {np.dtype(t).kind for t in types}
        if (('b' in kinds and len(kinds) > 1)
                or (kinds.intersection('iuf') and (kinds.intersection('UST') or type(None) in types))):
            names = ', '.join(sorted(t.__name__ for t in types))
            raise ValueError(f"Cannot infer a common dtype for mixed types: {names}.")
        if not kinds <= set('iuf'):
            return cls.__check_edgecases(spec, values[0])[1]

        dtype = np.result_type(*types)
        if dtype.kind != 'f' or not kinds.intersection('iu'):
            return dtype.type
        # NumPy promotes uint64 and signed integers to float64. Prefer an
        # integer type when all values fit in it, even above 2**53.
        if 'f' not in kinds:
            if all(i >= 0 for i in cls.__sequence_integers(values)):
                return np.uint64
            if all(i <= np.iinfo(np.int64).max for i in cls.__sequence_integers(values)):
                return np.int64
            raise ValueError("Cannot represent all values in a single integer dtype.")

        bits = np.finfo(dtype).nmant + 1
        limit = 1 << bits
        if types == {int, float}:
            integers = (x for x in values if type(x) is int)
        else:
            integers = cls.__sequence_integers(values, bits)
        for item in integers:
            if abs(item) > limit and int(dtype.type(item)) != item:
                raise ValueError(f"Cannot represent all integer values exactly as {dtype}.")
        return dtype.type

    @classmethod
    def __check_edgecases(cls, spec, value):  # noqa: C901
        """
        Check edge cases in converting data to a dtype
        """
        # Check for complex numbers first
        cls.__check_for_complex_numbers(value)
        if value is None:
            # Data is missing. Determine dtype from spec
            dt = spec.dtype
            if isinstance(dt, RefSpec):
                dt = dt.reftype
            return None, dt
        if isinstance(spec.dtype, list):
            # compound dtype - Since the I/O layer needs to determine how to handle these,
            # return the list of DtypeSpecs
            return value, spec.dtype
        if isinstance(value, DataIO):
            # data is wrapped for I/O via DataIO
            if value.data is None:
                # Data is missing so DataIO.dtype must be set to determine the dtype
                return value, value.dtype
            else:
                # Determine the dtype from the DataIO.data
                return value, cls.convert_dtype(spec, value.data)[1]
        if spec.dtype is None or spec.dtype == 'numeric' or type(value) in cls.__no_convert:
            # infer type from value
            if hasattr(value, 'dtype'):  # covers numpy types, Zarr Array, AbstractDataChunkIterator
                if spec.dtype == 'numeric':
                    cls.__check_convert_numeric(value.dtype.type)
                if np.issubdtype(value.dtype, np.str_):
                    ret_dtype = 'utf8'
                elif np.issubdtype(value.dtype, np.bytes_):
                    ret_dtype = 'ascii'
                elif np.issubdtype(value.dtype, np.dtype('O')):
                    # Only variable-length strings should ever appear as generic objects.
                    # Everything else should have a well-defined type
                    ret_dtype = 'utf8'
                elif value.dtype.kind == 'T':
                    # numpy variable-length strings (StringDType)
                    ret_dtype = 'utf8'
                else:
                    ret_dtype = value.dtype.type
                return value, ret_dtype
            if isinstance(value, (list, tuple)):
                if len(value) == 0:
                    msg = "Cannot infer dtype of empty list or tuple. Please use numpy array with specified dtype."
                    raise ValueError(msg)
                return value, cls.__infer_sequence_dtype(spec, value)
            ret_dtype = type(value)
            if spec.dtype == 'numeric':
                cls.__check_convert_numeric(ret_dtype)
            if ret_dtype is str:
                ret_dtype = 'utf8'
            elif ret_dtype is bytes:
                ret_dtype = 'ascii'
            return value, ret_dtype
        if isinstance(spec.dtype, RefSpec):
            if not isinstance(value, ReferenceBuilder):
                msg = "got RefSpec for value of type %s" % type(value)
                raise ValueError(msg)
            return value, spec.dtype
        if spec.dtype is not None and spec.dtype not in cls.__dtypes:  # pragma: no cover
            msg = "unrecognized dtype: %s -- cannot convert value" % spec.dtype
            raise ValueError(msg)
        return None, None

    _const_arg = '__constructor_arg'

    @staticmethod
    @docval({'name': 'name', 'type': str, 'doc': 'the name of the constructor argument'},
            is_method=False)
    def constructor_arg(**kwargs):
        '''Decorator to override the default mapping scheme for a given constructor argument.

        Decorate ObjectMapper methods with this function when extending ObjectMapper to override the default
        scheme for mapping between AbstractContainer and Builder objects. The decorated method should accept as its
        first argument the Builder object that is being mapped. The method should return the value to be passed
        to the target AbstractContainer class constructor argument given by *name*.
        '''
        name = getargs('name', kwargs)
        return _constructor_arg(name)

    _obj_attr = '__object_attr'

    @staticmethod
    @docval({'name': 'name', 'type': str, 'doc': 'the name of the constructor argument'},
            is_method=False)
    def object_attr(**kwargs):
        '''Decorator to override the default mapping scheme for a given object attribute.

        Decorate ObjectMapper methods with this function when extending ObjectMapper to override the default
        scheme for mapping between AbstractContainer and Builder objects. The decorated method should accept as its
        first argument the AbstractContainer object that is being mapped. The method should return the child Builder
        object (or scalar if the object attribute corresponds to an AttributeSpec) that represents the
        attribute given by *name*.
        '''
        name = getargs('name', kwargs)
        return _object_attr(name)

    @staticmethod
    def __is_attr(attr_val):
        return hasattr(attr_val, _obj_attr)

    @staticmethod
    def __get_obj_attr(attr_val):
        return getattr(attr_val, _obj_attr)

    @staticmethod
    def __is_constructor_arg(attr_val):
        return hasattr(attr_val, _const_arg)

    @staticmethod
    def __get_cargname(attr_val):
        return getattr(attr_val, _const_arg)

    @ExtenderMeta.post_init
    def __gather_procedures(cls, name, bases, classdict):
        if hasattr(cls, 'constructor_args'):
            cls.constructor_args = copy(cls.constructor_args)
        else:
            cls.constructor_args = dict()
        if hasattr(cls, 'obj_attrs'):
            cls.obj_attrs = copy(cls.obj_attrs)
        else:
            cls.obj_attrs = dict()
        for name, func in cls.__dict__.items():
            if cls.__is_constructor_arg(func):
                cls.constructor_args[cls.__get_cargname(func)] = getattr(cls, name)
            elif cls.__is_attr(func):
                cls.obj_attrs[cls.__get_obj_attr(func)] = getattr(cls, name)

    @docval({'name': 'spec', 'type': (DatasetSpec, GroupSpec),
             'doc': 'The specification for mapping objects to builders'})
    def __init__(self, **kwargs):
        """ Create a map from AbstractContainer attributes to specifications """
        self.logger = logging.getLogger('%s.%s' % (self.__class__.__module__, self.__class__.__qualname__))
        spec = getargs('spec', kwargs)
        self.__spec = spec
        self.__data_type_key = spec.type_key()
        self.__spec2attr = dict()
        self.__attr2spec = dict()
        self.__spec2carg = dict()
        self.__carg2spec = dict()
        self.__map_spec(spec)

    @property
    def spec(self):
        ''' the Spec used in this ObjectMapper '''
        return self.__spec

    @_constructor_arg('name')
    def get_container_name(self, *args):
        builder = args[0]
        return builder.name

    @classmethod
    @docval({'name': 'spec', 'type': Spec, 'doc': 'the specification to get the name for'})
    def convert_dt_name(cls, **kwargs):
        '''Construct the attribute name corresponding to a specification'''
        spec = getargs('spec', kwargs)
        name = cls.__get_data_type(spec)
        s1 = re.sub('(.)([A-Z][a-z]+)', r'\1_\2', name)
        name = re.sub('([a-z0-9])([A-Z])', r'\1_\2', s1).lower()
        if name[-1] != 's' and spec.is_many():
            name += 's'
        return name

    @classmethod
    def __get_fields(cls, name_stack, all_names, spec):
        name = spec.name
        if spec.name is None:
            name = cls.convert_dt_name(spec)
        name_stack.append(name)
        name = '__'.join(name_stack)
        # TODO address potential name clashes, e.g., quantity '*' subgroups and links of same data_type_inc will
        # have the same name
        all_names[name] = spec
        if isinstance(spec, BaseStorageSpec):
            if not (spec.data_type_def is None and spec.data_type_inc is None):
                # don't get names for components in data_types
                name_stack.pop()
                return
            for subspec in spec.attributes:
                cls.__get_fields(name_stack, all_names, subspec)
            if isinstance(spec, GroupSpec):
                for subspec in spec.datasets:
                    cls.__get_fields(name_stack, all_names, subspec)
                for subspec in spec.groups:
                    cls.__get_fields(name_stack, all_names, subspec)
                for subspec in spec.links:
                    cls.__get_fields(name_stack, all_names, subspec)
        name_stack.pop()

    @classmethod
    @docval({'name': 'spec', 'type': Spec, 'doc': 'the specification to get the object attribute names for'})
    def get_attr_names(cls, **kwargs):
        '''Get the attribute names for each subspecification in a Spec'''
        spec = getargs('spec', kwargs)
        names = OrderedDict()
        for subspec in spec.attributes:
            cls.__get_fields(list(), names, subspec)
        if isinstance(spec, GroupSpec):
            for subspec in spec.groups:
                cls.__get_fields(list(), names, subspec)
            for subspec in spec.datasets:
                cls.__get_fields(list(), names, subspec)
            for subspec in spec.links:
                cls.__get_fields(list(), names, subspec)
        return names

    def __map_spec(self, spec):
        attr_names = self.get_attr_names(spec)
        for k, v in attr_names.items():
            self.map_spec(k, v)

    @docval({"name": "attr_name", "type": str, "doc": "the name of the object to map"},
            {"name": "spec", "type": Spec, "doc": "the spec to map the attribute to"})
    def map_attr(self, **kwargs):
        """ Map an attribute to spec. Use this to override default behavior """
        attr_name, spec = getargs('attr_name', 'spec', kwargs)
        self.__spec2attr[spec] = attr_name
        self.__attr2spec[attr_name] = spec

    @docval({"name": "attr_name", "type": str, "doc": "the name of the attribute"})
    def get_attr_spec(self, **kwargs):
        """ Return the Spec for a given attribute """
        attr_name = getargs('attr_name', kwargs)
        return self.__attr2spec.get(attr_name)

    @docval({"name": "carg_name", "type": str, "doc": "the name of the constructor argument"})
    def get_carg_spec(self, **kwargs):
        """ Return the Spec for a given constructor argument """
        carg_name = getargs('carg_name', kwargs)
        return self.__carg2spec.get(carg_name)

    @docval({"name": "const_arg", "type": str, "doc": "the name of the constructor argument to map"},
            {"name": "spec", "type": Spec, "doc": "the spec to map the attribute to"})
    def map_const_arg(self, **kwargs):
        """ Map an attribute to spec. Use this to override default behavior """
        const_arg, spec = getargs('const_arg', 'spec', kwargs)
        self.__spec2carg[spec] = const_arg
        self.__carg2spec[const_arg] = spec

    @docval({"name": "spec", "type": Spec, "doc": "the spec to map the attribute to"})
    def unmap(self, **kwargs):
        """ Removing any mapping for a specification. Use this to override default mapping """
        spec = getargs('spec', kwargs)
        self.__spec2attr.pop(spec, None)
        self.__spec2carg.pop(spec, None)

    @docval({"name": "attr_carg", "type": str, "doc": "the constructor argument/object attribute to map this spec to"},
            {"name": "spec", "type": Spec, "doc": "the spec to map the attribute to"})
    def map_spec(self, **kwargs):
        """ Map the given specification to the construct argument and object attribute """
        spec, attr_carg = getargs('spec', 'attr_carg', kwargs)
        self.map_const_arg(attr_carg, spec)
        self.map_attr(attr_carg, spec)

    NO_OVERRIDE = object()  # sentinel an override function returns to fall through to the built/read value

    def __get_override_carg(self, argname, builder, manager):
        if argname in self.constructor_args:
            self.logger.debug("        Calling override function for constructor argument '%s'" % argname)
            func = self.constructor_args[argname]
            return func(self, builder, manager)
        return self.NO_OVERRIDE

    def __get_override_attr(self, name, container, manager):
        if name in self.obj_attrs:
            self.logger.debug("        Calling override function for attribute '%s'" % name)
            func = self.obj_attrs[name]
            return func(self, container, manager)
        return self.NO_OVERRIDE

    @docval({"name": "spec", "type": Spec, "doc": "the spec to get the attribute for"},
            returns='the attribute name', rtype=str)
    def get_attribute(self, **kwargs):
        ''' Get the object attribute name for the given Spec '''
        spec = getargs('spec', kwargs)
        val = self.__spec2attr.get(spec, None)
        return val

    @docval({"name": "spec", "type": Spec, "doc": "the spec to get the attribute value for"},
            {"name": "container", "type": AbstractContainer, "doc": "the container to get the attribute value from"},
            {"name": "manager", "type": BuildManager, "doc": "the BuildManager used for managing this build"},
            returns='the value of the attribute')
    def get_attr_value(self, **kwargs):
        ''' Get the value of the attribute corresponding to this spec from the given container '''
        spec, container, manager = getargs('spec', 'container', 'manager', kwargs)
        attr_name = self.get_attribute(spec)
        if attr_name is None:
            return None
        override = self.__get_override_attr(attr_name, container, manager)
        if override is not self.NO_OVERRIDE and override is not None:
            return override
        # No override function is registered (NO_OVERRIDE), or an override function returned None. In
        # both cases the value is resolved from the container attribute.
        # TODO(HDMF 8.0): return None directly when an override function returns None, instead of
        # falling through to the container attribute.
        try:
            attr_val = getattr(container, attr_name)
        except AttributeError:
            msg = ("%s '%s' does not have attribute '%s' for mapping to spec: %s"
                    % (container.__class__.__name__, container.name, attr_name, spec))
            raise ContainerConfigurationError(msg)
        if isinstance(attr_val, TermSetWrapper):
            attr_val = attr_val.value
        if attr_val is not None:
            attr_val = self.__convert_string(attr_val, spec)
            spec_dt = self.__get_data_type(spec)
            if spec_dt is not None:
                try:
                    attr_val = self.__filter_by_spec_dt(attr_val, spec_dt, manager)
                except ValueError as e:
                    msg = ("%s '%s' attribute '%s' has unexpected type."
                            % (container.__class__.__name__, container.name, attr_name))
                    raise ContainerConfigurationError(msg) from e
        if override is None and attr_val is not None:
            warnings.warn(
                "Override function for attribute '%s' returned None, so the container's attribute "
                "value is used. In HDMF 8.0, a None return will set the attribute to None; return "
                "ObjectMapper.NO_OVERRIDE to keep using the container's attribute value." % attr_name,
                DeprecationWarning, stacklevel=2,
            )
        # attr_val can be None, an AbstractContainer, or a list of AbstractContainers
        return attr_val

    @classmethod
    def __get_data_type(cls, spec):
        ret = None
        if isinstance(spec, LinkSpec):
            ret = spec.target_type
        elif isinstance(spec, BaseStorageSpec):
            if spec.data_type_def is not None:
                ret = spec.data_type_def
            elif spec.data_type_inc is not None:
                ret = spec.data_type_inc
            # else, untyped group/dataset spec
        # else, attribute spec
        return ret

    def __convert_string(self, value, spec):
        """Convert string types to the specified dtype."""
        def __apply_string_type(value, string_type):
            # NOTE: if a user passes a h5py.Dataset that is not wrapped with a hdmf.utils.StrDataset,
            # then this conversion may not be correct. Users should unpack their string h5py.Datasets
            # into a numpy array (or wrap them in StrDataset) before passing them to a container object.
            if is_array_like(value) and value.ndim == 0:
                # Array-API-conforming libraries such as zarr v3 return 0-d arrays from scalar indexing.
                value = value[()]
            if (hasattr(value, '__iter__') or is_array_like(value)) and not isinstance(value, (str, bytes)):
                return [__apply_string_type(item, string_type) for item in value]
            else:
                return string_type(value)

        ret = value
        if isinstance(spec, AttributeSpec):
            if 'text' in spec.dtype:
                if spec.shape is not None or spec.dims is not None:
                    ret = __apply_string_type(value, str)
                else:
                    ret = str(value)
        elif isinstance(spec, DatasetSpec):
            # TODO: make sure we can handle specs with data_type_inc set
            if spec.data_type_inc is None and spec.dtype is not None:
                string_type = None
                if 'text' in spec.dtype:
                    string_type = str
                elif 'ascii' in spec.dtype:
                    string_type = bytes
                elif 'isodatetime' in spec.dtype:
                    def string_type(x):
                        if isinstance(x, (str, bytes)):
                            return x  # already an ISO 8601 string, pass through
                        return x.isoformat()  # method works for both date and datetime
                if string_type is not None:
                    if spec.shape is not None or spec.dims is not None:
                        ret = __apply_string_type(value, string_type)
                    else:
                        ret = string_type(value)
                    # copy over any I/O parameters if they were specified
                    if isinstance(value, DataIO):
                        params = value.get_io_params()
                        params['data'] = ret
                        ret = value.__class__(**params)
        return ret

    def __filter_by_spec_dt(self, attr_value, spec_dt, build_manager):
        """Return a list of containers that match the spec data type.

        If attr_value is a container that does not match the spec data type, then None is returned.
        If attr_value is a collection, then a list of only the containers in the collection that match the
        spec data type are returned.
        Otherwise, attr_value is returned unchanged.

        spec_dt is a string representing a spec data type.

        Return None, an AbstractContainer, or a list of AbstractContainers
        """
        if isinstance(attr_value, AbstractContainer):
            if build_manager.is_sub_data_type(attr_value, spec_dt):
                return attr_value
            else:
                return None

        ret = attr_value
        if isinstance(attr_value, (list, tuple, set, dict)):
            if isinstance(attr_value, dict):
                attr_values = attr_value.values()
            else:
                attr_values = attr_value
            ret = []
            # NOTE: this will test collections of non-containers element-wise (e.g. lists of lists of ints)
            for c in attr_values:
                if self.__filter_by_spec_dt(c, spec_dt, build_manager) is not None:
                    ret.append(c)
            if len(ret) == 0:
                ret = None
        else:
            raise ValueError("Unexpected type for attr_value: %s. Only AbstractContainer, list, tuple, set, dict, are "
                             "allowed." % type(attr_value))
        return ret

    def __check_quantity(self, attr_value, spec, container):
        if attr_value is None and spec.required:
            attr_name = self.get_attribute(spec)
            msg = ("%s '%s' is missing required value for attribute '%s'."
                   % (container.__class__.__name__, container.name, attr_name))
            warnings.warn(msg, MissingRequiredBuildWarning)
            self.logger.debug('MissingRequiredBuildWarning: ' + msg)
        elif attr_value is not None and self.__get_data_type(spec) is not None:
            # quantity is valid only for specs with a data type or target type
            if isinstance(attr_value, AbstractContainer):
                attr_value = [attr_value]
            n = len(attr_value)
            if (n and isinstance(attr_value[0], AbstractContainer) and
                    ((n > 1 and not spec.is_many()) or (isinstance(spec.quantity, int) and n != spec.quantity))):
                attr_name = self.get_attribute(spec)
                msg = ("%s '%s' has %d values for attribute '%s' but spec allows %s."
                       % (container.__class__.__name__, container.name, n, attr_name, repr(spec.quantity)))
                warnings.warn(msg, IncorrectQuantityBuildWarning)
                self.logger.debug('IncorrectQuantityBuildWarning: ' + msg)

    @docval({"name": "spec", "type": Spec, "doc": "the spec to get the constructor argument for"},
            returns="the name of the constructor argument", rtype=str)
    def get_const_arg(self, **kwargs):
        ''' Get the constructor argument for the given Spec '''
        spec = getargs('spec', kwargs)
        return self.__spec2carg.get(spec, None)

    @docval({"name": "container", "type": AbstractContainer, "doc": "the container to convert to a Builder"},
            {"name": "manager", "type": BuildManager, "doc": "the BuildManager to use for managing this build"},
            {"name": "parent", "type": GroupBuilder, "doc": "the parent of the resulting Builder", 'default': None},
            {"name": "source", "type": str,
             "doc": "the source of container being built i.e. file path", 'default': None},
            {"name": "builder", "type": BaseBuilder, "doc": "the Builder to build on", 'default': None},
            {"name": "matched_spec", "type": BaseStorageSpec,
             "doc": ("the position-resolved subspec for this container in its parent's spec tree, used to compute "
                     "dtype/shape for the new dataset builder before it exists. Stored on the resulting builder as "
                     "`builder.matched_spec` so post-creation consumers can read it without re-deriving the match."),
             'default': None},
            returns="the Builder representing the given AbstractContainer", rtype=Builder)
    def build(self, **kwargs):
        '''Convert an AbstractContainer to a Builder representation.

        References are not added but are queued to be added in the BuildManager.
        '''
        container, manager, parent, source = getargs('container', 'manager', 'parent', 'source', kwargs)
        builder, matched_spec = getargs('builder', 'matched_spec', kwargs)
        # The parent's subspec may declare a more general type than this container's, e.g., the generic
        # VectorData column of DynamicTable holding a VectorData subtype. Its dtype and shape were resolved from
        # that general type, so take dtype and shape from this type's own spec. Its added attributes still apply
        # (see all_attrs below).
        is_subtype_match = matched_spec is not None and matched_spec.data_type != self.__spec.data_type_def
        name = manager.get_builder_name(container)
        if isinstance(self.__spec, GroupSpec):
            self.logger.debug("Building %s '%s' as a group (source: %s)"
                              % (container.__class__.__name__, container.name, repr(source)))
            if builder is None:
                builder = GroupBuilder(name, parent=parent, source=source)
            if matched_spec is not None:
                self.__set_matched_spec(builder, matched_spec)
            self.__add_datasets(builder, self.__spec.datasets, container, manager, source)
            self.__add_groups(builder, self.__spec.groups, container, manager, source)
            self.__add_links(builder, self.__spec.links, container, manager, source)
        else:
            if builder is None:
                if not isinstance(container, Data):
                    msg = "'container' must be of type Data with DatasetSpec"
                    raise ValueError(msg)
                # Position override info has to be consumed before the dataset builder is created.
                # After creation, downstream code reads the override from builder.matched_spec instead.
                # The position subspec (when given) already has dtype/shape/dims merged from the def-site
                # type via namespace resolution at load time, so we just pick whichever spec is more specific.
                spec = matched_spec if matched_spec is not None and not is_subtype_match else self.spec
                dimension_labels, matched_shape = self.__get_spec_info(container.data, spec)
                if isinstance(spec.dtype, RefSpec):
                    self.logger.debug("Building %s '%s' as a dataset of references (source: %s)"
                                      % (container.__class__.__name__, container.name, repr(source)))
                    # create dataset builder with data=None as a placeholder. fill in with refs later
                    builder = DatasetBuilder(
                        name,
                        data=None,
                        parent=parent,
                        source=source,
                        dtype=spec.dtype.reftype,
                        matched_spec_shape=matched_shape,
                        dimension_labels=dimension_labels,
                    )
                    manager.queue_ref(self.__set_dataset_to_refs(builder, spec, container, manager))
                elif isinstance(spec.dtype, list):
                    # a compound dataset
                    self.logger.debug("Building %s '%s' as a dataset of compound dtypes (source: %s)"
                                      % (container.__class__.__name__, container.name, repr(source)))
                    # create dataset builder with data=None, dtype=None as a placeholder. fill in with refs later
                    builder = DatasetBuilder(
                        name,
                        data=None,
                        parent=parent,
                        source=source,
                        dtype=spec.dtype,
                        matched_spec_shape=matched_shape,
                        dimension_labels=dimension_labels,
                    )
                    manager.queue_ref(self.__set_compound_dataset_to_refs(builder, spec, container, manager))
                else:
                    # a regular dtype
                    if spec.dtype is None and self.__is_reftype(container.data):
                        self.logger.debug("Building %s '%s' containing references as a dataset of unspecified dtype "
                                          "(source: %s)"
                                          % (container.__class__.__name__, container.name, repr(source)))
                        # an unspecified dtype and we were given references
                        # create dataset builder with data=None as a placeholder. fill in with refs later
                        builder = DatasetBuilder(
                            name,
                            data=None,
                            parent=parent,
                            source=source,
                            dtype="object",
                            matched_spec_shape=matched_shape,
                            dimension_labels=dimension_labels,
                        )
                        manager.queue_ref(self.__set_untyped_dataset_to_refs(builder, container, manager))
                    else:
                        # a dataset that has no references, pass the conversion off to the convert_dtype method
                        self.logger.debug("Building %s '%s' as a dataset (source: %s)"
                                          % (container.__class__.__name__, container.name, repr(source)))
                        try:
                            if isinstance(container.data, TermSetWrapper):
                                data = container.data.value
                            else:
                                data = container.data
                            bldr_data, dtype = self.convert_dtype(spec, data)
                        except Exception as ex:
                            msg = f"could not resolve dtype for {type(container).__name__} '{container.name}'"
                            full_msg = f"{msg}: {str(ex)}"
                            raise Exception(full_msg) from ex

                        builder = DatasetBuilder(
                            name,
                            data=bldr_data,
                            parent=parent,
                            source=source,
                            dtype=dtype,
                            matched_spec_shape=matched_shape,
                            dimension_labels=dimension_labels,
                        )
                if matched_spec is not None:
                    self.__set_matched_spec(builder, matched_spec)

        # Combine def-site attrs with any inc-site additions from matched_spec. When an attribute
        # name appears in both (an inc-site refinement of a def-site attr), the dedup below keeps
        # the def-site spec object: the mapper's __spec2attr map is built at mapper init time from
        # self.__spec.attributes, so the inc-site refined spec object is not registered there
        # and `get_attribute(refined_spec)` would return None — silently dropping the attribute.
        # This means refinements like dtype=int8 are validation-only at write time today.
        # Two follow-ups would let refinements bind the write:
        #   - #1461: make namespace resolution recurse into named-untyped GroupSpec subspecs so
        #     matched_spec.attributes is complete for nested-typed subspecs.
        #   - #1462: fix __spec2attr's object-identity coupling so inc-site refined specs resolve
        #     to a container attribute name.
        # After both land, the def-site fallback below can be replaced with just matched_spec.
        # TODO: We should add validation in the AttributeSpec to make sure refinements are valid
        all_attrs = self.__spec.attributes + getattr(builder.matched_spec, 'attributes', tuple())
        all_attrs = list({a.name: a for a in all_attrs[::-1]}.values())
        self.__add_attributes(builder, all_attrs, container, manager)
        return builder

    def __get_matched_dimension(self, data_shape, spec_shape):
        """
        Determine which allowed shapes match the given data shape.

        Parameters
        ----------
        data_shape : tuple or list of int
            The shape of the data being validated.
        spec_shape : list of list
            A list of alternative shapes, where each element is itself a shape
            specification (a list of dimension lengths or ``None``, where ``None``
            means any length is allowed for that dimension).

        Returns
        -------
        list of int
            A list of indices into ``spec_shape`` whose shape specifications match
            ``data_shape``. Returns an empty list if no shapes match.
        """
        match_shape_inds = list()
        for i, s in enumerate(spec_shape):
            # skip this shape if it has a different number of dimensions from the data
            if len(s) != len(data_shape):
                continue
            # check each dimension. None means any length is allowed
            match = True
            for j, d in enumerate(data_shape):
                if s[j] is not None and s[j] != d:
                    match = False
                    break
            if match:
                match_shape_inds.append(i)
        return match_shape_inds

    def __get_spec_info(self, data, spec):
        """
        Determine the dimension labels and shape for data based on the allowed shapes in the spec.

        This method compares the shape of ``data`` against the allowed shapes defined in
        ``spec.shape`` and, if possible, selects the best-matching shape and corresponding
        dimension labels from ``spec.dims``.

        Parameters
        ----------
        data
            The data object whose shape is to be matched against the specification. This may be
            any array-like object supported by :func:`get_data_shape`.
        spec
            The DatasetSpec or AttributeSpec providing ``shape``, ``dims``, and ``dtype`` to
            match against. When ``spec.dtype`` is a list (compound dtype), or a ``RefSpec``, or
            when ``data`` holds references, the data is treated as 1D with length equal to
            ``len(data)`` for the purpose of shape matching, since the backend writes such
            datasets 1D with one element per entry.

        Returns
        -------
        tuple
            A 2-tuple ``(dims, shape)`` where:

            * ``dims`` is either ``None`` or a tuple of selected dimension labels.
            * ``shape`` is either ``None`` or a tuple of dimension lengths corresponding to
              the best-matching allowed shape.

            If no matching shape is found, or if ``spec.shape`` is ``None``, the method
            returns ``(None, None)``.
        """
        spec_shape = spec.shape
        spec_dims = spec.dims
        if spec_shape is None:
            return None, None
        else:
            if isinstance(spec.dtype, (list, RefSpec)) or self.__is_reftype(data):
                # A compound (list) or reference dataset is written 1D with one element per entry, so
                # treat it as 1D of length len(data). This covers references declared in the spec
                # (RefSpec) as well as an untyped column whose data are references. Using
                # get_data_shape here would recurse into reference targets (e.g. a DynamicTable,
                # which is len()/index-able) and report a spurious higher-rank shape, yielding a
                # maxshape whose rank does not match the 1D dataset the backend actually writes.
                data_shape = (_get_length(data),)
            else:
                data_shape = get_data_shape(data)

            if isinstance(spec_shape[0], list):
                match_shape_inds = self.__get_matched_dimension(data_shape, spec_shape)
                if len(match_shape_inds) == 0:
                    # no matches found
                    msg = "Shape of data does not match any allowed shapes in spec '%s'" % self.spec.path
                    warnings.warn(msg, IncorrectDatasetShapeBuildWarning)
                    return None, None
                elif len(match_shape_inds) == 1:
                    if spec_dims is not None:
                        return tuple(spec_dims[match_shape_inds[0]]), tuple(spec_shape[match_shape_inds[0]])
                    else:
                        return spec_dims, tuple(spec_shape[match_shape_inds[0]])
                else:
                    count_nones = [len([x for x in spec_shape[k] if x is None]) for k in match_shape_inds]
                    index_min_count = count_nones.index(min(count_nones))
                    best_match_ind = match_shape_inds[index_min_count]
                    if spec_dims is not None:
                        return tuple(spec_dims[best_match_ind]), tuple(spec_shape[best_match_ind])
                    else:
                        return spec_dims, tuple(spec_shape[best_match_ind])
            else:
                if len(data_shape) != len(spec_shape):
                    msg = "Shape of data does not match shape in spec '%s'" % self.spec.path
                    warnings.warn(msg, IncorrectDatasetShapeBuildWarning)
                    return None, None
                # check each dimension. None means any length is allowed
                match = True
                for j, d in enumerate(data_shape):
                    if spec_shape[j] is not None and spec_shape[j] != d:
                        match = False
                        break
                if not match:
                    msg = "Shape of data does not match shape in spec '%s'" % self.spec.path
                    warnings.warn(msg, IncorrectDatasetShapeBuildWarning)
                    return None, None
                # shape is a single list of allowed dimension lengths
                if spec_dims is not None:
                    return tuple(spec_dims), tuple(spec_shape)
                else:
                    return None, tuple(spec_shape)

    def __is_reftype(self, data):
        if (isinstance(data, AbstractDataChunkIterator) or
                (isinstance(data, DataIO) and isinstance(data.data, AbstractDataChunkIterator))):
            return False

        tmp = data
        while _is_collection(tmp) and not isinstance(tmp, AbstractContainer):
            tmptmp = None
            for t in tmp:
                # In case of a numeric array stop the iteration at the first element to avoid long-running loop
                if isinstance(_unwrap_scalar(t), (int, float, complex, bool)):
                    break
                if _is_collection(t) and _get_length(t) > 0 and not isinstance(t, AbstractContainer):
                    tmptmp = tmp[0]
                    break
            if tmptmp is not None:
                break
            else:
                if _get_length(tmp) == 0:
                    tmp = None
                else:
                    tmp = tmp[0]
        if isinstance(tmp, AbstractContainer):
            return True
        else:
            return False

    def __set_dataset_to_refs(self, builder, spec, container, build_manager):
        self.logger.debug("Queueing set dataset of references %s '%s' to reference builder(s)"
                          % (builder.__class__.__name__, builder.name))

        def _filler():
            builder.data = self.__get_ref_builder(builder, spec.dtype, spec.shape, container, build_manager)

        return _filler

    def __set_compound_dataset_to_refs(self, builder, spec, container, build_manager):
        self.logger.debug("Queueing convert compound dataset %s '%s' and set any references to reference builders"
                          % (builder.__class__.__name__, builder.name))

        def _filler():
            self.logger.debug("Converting compound dataset %s '%s' and setting any references to reference builders"
                              % (builder.__class__.__name__, builder.name))
            # convert the reference part(s) of a compound dataset to ReferenceBuilders, row by row
            refs = [(i, subt) for i, subt in enumerate(spec.dtype) if isinstance(subt.dtype, RefSpec)]
            bldr_data = list()
            for i, row in enumerate(container.data):
                row = _unwrap_scalar(row)
                tmp = list(row)
                for j, subt in refs:
                    tmp[j] = self.__get_ref_builder(builder, subt.dtype, None, row[j], build_manager)
                bldr_data.append(tuple(tmp))
            try:
                from hdmf_zarr import ZarrDataIO
                HDMF_ZARR_INSTALLED = True
            except ModuleNotFoundError:
                HDMF_ZARR_INSTALLED = False
            if isinstance(container.data, H5DataIO):
                # This is here to support appending a dataset of references.
                bldr_data = H5DataIO(bldr_data, **container.data.get_io_params())
            elif HDMF_ZARR_INSTALLED and isinstance(container.data, ZarrDataIO):
                # This is here to support appending a dataset of references.
                bldr_data = ZarrDataIO(bldr_data, **container.data.get_io_params())
            builder.data = bldr_data

        return _filler

    def __set_untyped_dataset_to_refs(self, builder, container, build_manager):
        self.logger.debug("Queueing set untyped dataset %s '%s' to reference builders"
                          % (builder.__class__.__name__, builder.name))

        def _filler():
            self.logger.debug("Setting untyped dataset %s '%s' to list of reference builders"
                              % (builder.__class__.__name__, builder.name))
            bldr_data = list()
            for d in container.data:
                if d is None:
                    bldr_data.append(None)
                else:
                    target_builder = self.__get_target_builder(d, build_manager, builder)
                    bldr_data.append(ReferenceBuilder(target_builder))
            if isinstance(container.data, H5DataIO):
                # This is here to support appending a dataset of references.
                bldr_data = H5DataIO(bldr_data, **container.data.get_io_params())
            builder.data = bldr_data

        return _filler

    def __get_ref_builder(self, builder, dtype, shape, container, build_manager):
        self.logger.debug("Setting object reference dataset on %s '%s' data"
                          % (builder.__class__.__name__, builder.name))
        if isinstance(container, Data):
            self.logger.debug("Setting %s '%s' data to list of reference builders"
                              % (builder.__class__.__name__, builder.name))
            bldr_data = list()
            for d in container.data:
                target_builder = self.__get_target_builder(d, build_manager, builder)
                bldr_data.append(ReferenceBuilder(target_builder))
            if isinstance(container.data, H5DataIO):
                # This is here to support appending a dataset of references.
                bldr_data = H5DataIO(bldr_data, **container.data.get_io_params())
        else:
            self.logger.debug("Setting %s '%s' data to reference builder"
                              % (builder.__class__.__name__, builder.name))
            target_builder = self.__get_target_builder(container, build_manager, builder)
            bldr_data = ReferenceBuilder(target_builder)
        return bldr_data

    def __get_target_builder(self, container, build_manager, builder):
        target_builder = build_manager.get_builder(container)
        if target_builder is None:
            raise ReferenceTargetNotBuiltError(builder, container)
        return target_builder

    def __add_attributes(self, builder, attributes, container, build_manager):
        if attributes:
            self.logger.debug("Adding attributes from %s '%s' to %s '%s'"
                              % (container.__class__.__name__, container.name,
                                 builder.__class__.__name__, builder.name))
        for spec in attributes:
            self.logger.debug("    Adding attribute for spec name: %s (dtype: %s)"
                              % (repr(spec.name), spec.dtype.__class__.__name__))
            if spec.value is not None:
                attr_value = spec.value
            else:
                attr_value = self.get_attr_value(spec, container, build_manager)
                if attr_value is None:
                    attr_value = spec.default_value

            attr_value = self.__check_ref_resolver(attr_value)

            self.__check_quantity(attr_value, spec, container)
            if attr_value is None:
                self.logger.debug("        Skipping empty attribute")
                continue

            if isinstance(spec.dtype, RefSpec):
                if not self.__is_reftype(attr_value):
                    msg = ("invalid type for reference '%s' (%s) - must be AbstractContainer"
                           % (spec.name, type(attr_value)))
                    raise ValueError(msg)

                build_manager.queue_ref(self.__set_attr_to_ref(builder, attr_value, build_manager, spec))
                continue
            else:
                try:
                    attr_value, attr_dtype = self.convert_dtype(spec, attr_value)
                except Exception as ex:
                    msg = 'could not convert %s for %s %s' % (spec.name, type(container).__name__, container.name)
                    raise BuildError(builder, msg) from ex

                # do not write empty or null valued objects
                self.__check_quantity(attr_value, spec, container)
                if attr_value is None:
                    self.logger.debug("        Skipping empty attribute")
                    continue
            builder.set_attribute(spec.name, attr_value)

    def __set_attr_to_ref(self, builder, attr_value, build_manager, spec):
        self.logger.debug("Queueing set reference attribute on %s '%s' attribute '%s' to %s"
                          % (builder.__class__.__name__, builder.name, spec.name,
                             attr_value.__class__.__name__))

        def _filler():
            self.logger.debug("Setting reference attribute on %s '%s' attribute '%s' to %s"
                              % (builder.__class__.__name__, builder.name, spec.name,
                                 attr_value.__class__.__name__))
            target_builder = self.__get_target_builder(attr_value, build_manager, builder)
            ref_attr_value = ReferenceBuilder(target_builder)
            builder.set_attribute(spec.name, ref_attr_value)

        return _filler

    def __add_links(self, builder, links, container, build_manager, source):
        if links:
            self.logger.debug("Adding links from %s '%s' to %s '%s'"
                              % (container.__class__.__name__, container.name,
                                 builder.__class__.__name__, builder.name))
        for spec in links:
            self.logger.debug("    Adding link for spec name: %s, target_type: %s"
                              % (repr(spec.name), repr(spec.target_type)))
            attr_value = self.get_attr_value(spec, container, build_manager)
            self.__check_quantity(attr_value, spec, container)
            if attr_value is None:
                self.logger.debug("        Skipping link - no attribute value")
                continue
            self.__add_containers(builder, spec, attr_value, build_manager, source, container)

    def __add_datasets(self, builder, datasets, container, build_manager, source):
        if datasets:
            self.logger.debug("Adding datasets from %s '%s' to %s '%s'"
                              % (container.__class__.__name__, container.name,
                                 builder.__class__.__name__, builder.name))
        for spec in datasets:
            self.logger.debug("    Adding dataset for spec name: %s (dtype: %s)"
                              % (repr(spec.name), spec.dtype.__class__.__name__))
            attr_value = self.get_attr_value(spec, container, build_manager)
            self.__check_quantity(attr_value, spec, container)
            if attr_value is None:
                self.logger.debug("        Skipping dataset - no attribute value")
                continue
            attr_value = self.__check_ref_resolver(attr_value)
            if isinstance(attr_value, LinkBuilder):
                self.logger.debug("        Adding %s '%s' for spec name: %s, %s: %s, %s: %s"
                                  % (attr_value.name, attr_value.__class__.__name__,
                                     repr(spec.name),
                                     spec.def_key(), repr(spec.data_type_def),
                                     spec.inc_key(), repr(spec.data_type_inc)))
                builder.set_link(attr_value)  # add the existing builder
            elif spec.data_type_def is None and spec.data_type_inc is None:  # untyped, named dataset
                if spec.name in builder.datasets:
                    sub_builder = builder.datasets[spec.name]
                    self.logger.debug("        Retrieving existing DatasetBuilder '%s' for spec name %s and adding "
                                      "attributes" % (sub_builder.name, repr(spec.name)))
                else:
                    self.logger.debug("        Converting untyped dataset for spec name %s to spec dtype %s"
                                      % (repr(spec.name), repr(spec.dtype)))
                    try:
                        data, dtype = self.convert_dtype(spec, attr_value)
                    except Exception as ex:
                        msg = 'could not convert \'%s\' for %s \'%s\''
                        msg = msg % (spec.name, type(container).__name__, container.name)
                        raise BuildError(builder, msg) from ex
                    self.logger.debug("        Adding untyped dataset for spec name %s and adding attributes"
                                      % repr(spec.name))

                    dimension_labels, matched_shape = self.__get_spec_info(data, spec)

                    sub_builder = DatasetBuilder(
                        spec.name,
                        data,
                        parent=builder,
                        source=source,
                        dtype=dtype,
                        matched_spec_shape=matched_shape,
                        dimension_labels=dimension_labels
                    )
                    builder.set_dataset(sub_builder)
                self.__set_matched_spec(sub_builder, spec)
                self.__add_attributes(sub_builder, spec.attributes, container, build_manager)
            else:
                self.logger.debug("        Adding typed dataset for spec name: %s, %s: %s, %s: %s"
                                  % (repr(spec.name),
                                     spec.def_key(), repr(spec.data_type_def),
                                     spec.inc_key(), repr(spec.data_type_inc)))
                self.__add_containers(builder, spec, attr_value, build_manager, source, container)

    def __add_groups(self, builder, groups, container, build_manager, source):
        if groups:
            self.logger.debug("Adding groups from %s '%s' to %s '%s'"
                              % (container.__class__.__name__, container.name,
                                 builder.__class__.__name__, builder.name))
        for spec in groups:
            if spec.data_type_def is None and spec.data_type_inc is None:
                self.logger.debug("    Adding untyped group for spec name: %s" % repr(spec.name))
                # we don't need to get attr_name since any named group does not have the concept of value
                sub_builder = builder.groups.get(spec.name)
                if sub_builder is None:
                    sub_builder = GroupBuilder(spec.name, source=source)
                self.__set_matched_spec(sub_builder, spec)
                self.__add_attributes(sub_builder, spec.attributes, container, build_manager)
                self.__add_datasets(sub_builder, spec.datasets, container, build_manager, source)
                self.__add_links(sub_builder, spec.links, container, build_manager, source)
                self.__add_groups(sub_builder, spec.groups, container, build_manager, source)
                empty = sub_builder.is_empty()
                if not empty or (empty and spec.required):
                    if sub_builder.name not in builder.groups:
                        builder.set_group(sub_builder)
            else:
                self.logger.debug("    Adding group for spec name: %s, %s: %s, %s: %s"
                                  % (repr(spec.name),
                                     spec.def_key(), repr(spec.data_type_def),
                                     spec.inc_key(), repr(spec.data_type_inc)))
                attr_value = self.get_attr_value(spec, container, build_manager)
                self.__check_quantity(attr_value, spec, container)
                if attr_value is not None:
                    self.__add_containers(builder, spec, attr_value, build_manager, source, container)

    def __add_containers(self, builder, spec, value, build_manager, source, parent_container):
        if isinstance(value, AbstractContainer):
            self.logger.debug("    Adding container %s '%s' with parent %s '%s' to %s '%s'"
                              % (value.__class__.__name__, value.name,
                                 parent_container.__class__.__name__, parent_container.name,
                                 builder.__class__.__name__, builder.name))
            if value.parent is None:
                if (value.container_source == parent_container.container_source or
                        build_manager.get_builder(value) is None):
                    # value was removed (or parent not set) and there is a link to it in same file
                    # or value was read from an external link
                    raise OrphanContainerBuildError(builder, value)

            if value.modified or build_manager.in_export_mode:
                # writing a newly instantiated container (modified is False only after read) or as if it is newly
                # instantiated (in_export_mode=True)
                self.logger.debug("    Building newly instantiated %s '%s'" % (value.__class__.__name__, value.name))
                if isinstance(spec, BaseStorageSpec):
                    new_builder = build_manager.build(value, source=source, matched_spec=spec)
                else:
                    new_builder = build_manager.build(value, source=source)
                # use spec to determine what kind of HDF5 object this AbstractContainer corresponds to
                if isinstance(spec, LinkSpec) or value.parent is not parent_container:
                    self.logger.debug("    Adding link to %s '%s' in %s '%s'"
                                      % (new_builder.__class__.__name__, new_builder.name,
                                         builder.__class__.__name__, builder.name))
                    builder.set_link(LinkBuilder(new_builder, name=spec.name, parent=builder))
                elif isinstance(spec, DatasetSpec):
                    self.logger.debug("    Adding dataset %s '%s' to %s '%s'"
                                      % (new_builder.__class__.__name__, new_builder.name,
                                         builder.__class__.__name__, builder.name))
                    builder.set_dataset(new_builder)
                else:
                    self.logger.debug("    Adding subgroup %s '%s' to %s '%s'"
                                      % (new_builder.__class__.__name__, new_builder.name,
                                         builder.__class__.__name__, builder.name))
                    builder.set_group(new_builder)
            elif value.container_source:  # make a link to an existing container
                if (value.container_source != parent_container.container_source
                        or value.parent is not parent_container):
                    self.logger.debug("    Building %s '%s' (container source: %s) and adding a link to it"
                                      % (value.__class__.__name__, value.name, value.container_source))
                    if isinstance(spec, BaseStorageSpec):
                        new_builder = build_manager.build(value, source=source, matched_spec=spec)
                    else:
                        new_builder = build_manager.build(value, source=source)
                    builder.set_link(LinkBuilder(new_builder, name=spec.name, parent=builder))
                else:
                    self.logger.debug("    Skipping build for %s '%s' because both it and its parents were read "
                                      "from the same source."
                                      % (value.__class__.__name__, value.name))
            else:
                raise ValueError("Found unmodified AbstractContainer with no source - '%s' with parent '%s'" %
                                 (value.name, parent_container.name))
        elif isinstance(value, list):
            for container in value:
                self.__add_containers(builder, spec, container, build_manager, source, parent_container)
        else:  # pragma: no cover
            msg = ("Received %s, expected AbstractContainer or a list of AbstractContainers."
                   % value.__class__.__name__)
            raise ValueError(msg)

    def __get_subspec_values(self, builder, spec, manager, guessed_links=None):
        """Get the values of the subspecs of ``spec`` from ``builder``.

        If ``guessed_links`` is a dict, each named link spec that was filled with a link of another name (see
        ``__get_named_link``) is added to it as a key, with the name of the link that was used as the value.
        """
        ret = dict()
        # First get attributes
        attributes = builder.attributes
        for attr_spec in spec.attributes:
            attr_val = attributes.get(attr_spec.name)
            if attr_val is None:
                continue
            if isinstance(attr_val, (GroupBuilder, DatasetBuilder)):
                ret[attr_spec] = manager.construct(attr_val)
            elif isinstance(attr_val, ReferenceBuilder):
                ret[attr_spec] = manager.construct(attr_val.builder)
            else:
                attr_val = self.__parse_if_datetime(attr_val, attr_spec)
                ret[attr_spec] = self.__cast_scalar_to_spec_dtype(attr_val, attr_spec)
        if isinstance(spec, GroupSpec):
            if not isinstance(builder, GroupBuilder):  # pragma: no cover
                raise ValueError("__get_subspec_values - must pass GroupBuilder with GroupSpec")
            # first aggregate links by data type and separate them
            # by group and dataset
            groups = dict(builder.groups)  # make a copy so we can separate links
            datasets = dict(builder.datasets)  # make a copy so we can separate links
            links = builder.links
            link_dt = dict()
            for link_builder in links.values():
                target = link_builder.builder
                if isinstance(target, DatasetBuilder):
                    datasets[link_builder.name] = target
                else:
                    groups[link_builder.name] = target
                self.__index_link_target(link_dt, target, manager)
            # now assign links to their respective specification
            consumed_link_names = self.__get_link_values(spec, links, link_dt, manager, ret, guessed_links)
            # remove named links already resolved above so they are not also
            # picked up by generic data-type matching in __get_sub_builders
            for name in consumed_link_names:
                groups.pop(name, None)
                datasets.pop(name, None)
            # now process groups and datasets
            self.__get_sub_builders(groups, spec.groups, manager, ret, guessed_links)
            self.__get_sub_builders(datasets, spec.datasets, manager, ret, guessed_links)
        elif isinstance(spec, DatasetSpec):
            if not isinstance(builder, DatasetBuilder):  # pragma: no cover
                raise ValueError("__get_subspec_values - must pass DatasetBuilder with DatasetSpec")
            if (spec.shape is None and getattr(builder.data, 'shape', None) == (1,) and
                    type(builder.data[0]) is not np.void):
                # if a scalar dataset is expected and a 1-element non-compound dataset is given, then read the dataset
                builder['data'] = builder.data[0]  # use dictionary reference instead of .data to bypass error
            # matched_spec is set by the parent matcher when this builder was paired to a subspec
            # position; fall back to spec for top-level / direct-construct callers that bypass it.
            data_spec = builder.matched_spec or spec
            ret[spec] = self.__parse_if_datetime(self.__check_ref_resolver(builder.data), data_spec)
        return ret

    def __get_link_values(self, spec, links, link_dt, manager, ret, guessed_links):
        """Add the values of the link specs of ``spec`` to ``ret`` and return the names of the named links used."""
        # a link may also be the child described by a group or dataset spec, so the names and types of those
        # specs count too when deciding whether a link could belong to another spec
        child_specs = list(spec.groups) + list(spec.datasets)
        named_link_names = {s.name for s in list(spec.links) + child_specs if s.name is not None}
        # target types of the named link specs that have no link of that name in the group, one per spec
        absent_named_target_types = [s.target_type for s in spec.links
                                     if s.name is not None and s.name not in links]
        unnamed_target_types = {s.target_type for s in spec.links if s.name is None}
        unnamed_target_types |= {s.data_type_def or s.data_type_inc for s in child_specs
                                 if s.name is None and (s.data_type_def or s.data_type_inc) is not None}
        consumed_link_names = set()
        for subspec in spec.links:
            if subspec.name is None:
                sub_builder = link_dt.get(subspec.target_type)
                if sub_builder is not None:
                    ret[subspec] = self.__flatten(sub_builder, subspec, manager)
            else:
                link_builder = self.__get_named_link(links, subspec, named_link_names, unnamed_target_types,
                                                     absent_named_target_types, manager)
                if link_builder is not None:
                    ret[subspec] = manager.construct(link_builder.builder)
                    consumed_link_names.add(link_builder.name)
                    if link_builder.name != subspec.name and guessed_links is not None:
                        guessed_links[subspec] = link_builder.name
        return consumed_link_names

    def __get_named_link(self, links, subspec, named_link_names, unnamed_target_types, absent_named_target_types,
                         manager):
        """Get the link builder for a named link spec, or None if the group has no link for it.

        Files written before a link spec was given a name may store the link under another name, e.g., the
        name of its target (ndx-pose < 0.4.0, see #1626). If the group has no link with the name of the spec,
        a link in the group is a candidate if its target matches the ``target_type`` of the spec, its name is
        not the name of another link, group, or dataset spec, no unnamed link, group, or dataset spec matches its
        target, and no other absent named link spec matches its target. The candidate is used only if it is the
        only one and no link skipped because several absent named link specs could claim it also matches the spec.
        Otherwise the named link is left unset, since filling it with the targets of several links, or filling
        several named links with the same target, is ambiguous (#1595).

        This fallback is a guess, so ``construct`` raises a ``FutureWarning`` when a value found this way is
        passed to the constructor. TODO(HDMF 8.0): remove the fallback. Extensions that renamed a link should
        read the old name in their own ``ObjectMapper``.
        """
        if subspec.name in links:
            return links[subspec.name]
        candidates = list()
        ambiguous = False
        for link_builder in links.values():
            if link_builder.name in named_link_names:
                continue
            target = link_builder.builder
            dt = manager.get_builder_dt(target)
            ns = manager.get_builder_ns(target)
            if dt is None or ns is None:
                continue
            target_types = set(manager.namespace_catalog.get_hierarchy(ns, dt))
            if subspec.target_type not in target_types or target_types & unnamed_target_types:
                continue
            # skip a link that another absent named link spec could also claim, e.g., two named links with the
            # same target type: the file does not say which of them the link is
            if sum(t in target_types for t in absent_named_target_types) > 1:
                # the skipped link could also be this named link, so no other link can be chosen for it either
                ambiguous = True
                continue
            candidates.append(link_builder)
        if len(candidates) == 1 and not ambiguous:
            self.logger.debug("    Using link '%s' for named link '%s', which is absent from the group"
                              % (candidates[0].name, subspec.name))
            return candidates[0]
        return None

    @staticmethod
    def __index_link_target(link_dt, target, manager):
        """Index a link target builder under its data type and all of its parent data types.

        Indexing across the full type hierarchy lets an anonymous link spec (matched by
        ``target_type``) also match targets that are subtypes of ``target_type``, mirroring the
        behavior used for sub-groups in ``__get_sub_builders``.
        """
        dt = manager.get_builder_dt(target)
        ns = manager.get_builder_ns(target)
        if dt is None or ns is None:
            return
        for parent_dt in manager.namespace_catalog.get_hierarchy(ns, dt):
            link_dt.setdefault(parent_dt, list()).append(target)

    @staticmethod
    def __check_ref_resolver(data):
        """
        Check if this dataset is a reference resolver, and invert it if so.
        """
        if isinstance(data, ReferenceResolver):
            return data.invert()
        return data

    @classmethod
    def __cast_scalar_to_spec_dtype(cls, value, spec):
        """Cast a Python int, float, or bool read for a scalar numeric spec to the numpy type of the spec dtype.

        h5py returns numeric attributes as numpy scalars, but backends that store attributes as JSON, such as Zarr,
        return Python scalars, which carry no precision. Cast those to the type the spec declares, e.g., ``3`` to
        ``np.int64(3)`` for an ``int64`` attribute, so that a value reads the same from every backend. A value that
        the spec dtype cannot hold exactly is returned unchanged.
        """
        if type(value) not in (int, float, bool) or spec.shape is not None or not isinstance(spec.dtype, str):
            return value
        dtype = cls.__dtypes.get(spec.dtype)
        if not (isinstance(dtype, type) and issubclass(dtype, np.generic)):
            return value  # text, ascii, and isodatetime specs
        try:
            cast = dtype(value)
        except (OverflowError, ValueError):
            return value
        # compare as Python scalars: numpy compares np.float32(0.1) == 0.1 in float32, which is True
        return cast if cast.item() == value else value

    @staticmethod
    def __parse_if_datetime(value, spec):
        """For specs with isodatetime/datetime dtype, parse stored ISO str/bytes back to datetime/date.

        Returns ``value`` unchanged when ``spec`` is not an attribute or dataset spec, or when its
        dtype is not isodatetime/datetime — so callers can invoke this unconditionally on every
        attribute/dataset value without first inspecting the dtype.

        Handles scalars, lists/tuples, numpy arrays, h5py datasets, and zarr arrays (eagerly
        materialized via the numpy array protocol). Idempotent: values whose elements are already
        parsed (or whose container type is unknown, e.g., a DataIO wrapper) pass through unchanged.
        """
        if not isinstance(spec, (AttributeSpec, DatasetSpec)):
            return value
        if getattr(spec, 'dtype', None) not in ('isodatetime', 'datetime'):
            return value
        if isinstance(value, (str, bytes)):
            return _parse_isoformat(value)
        if isinstance(value, (list, tuple)):
            return type(value)(_parse_isoformat(v) for v in value)
        if is_array_like(value):
            # Use the numpy array protocol so this works uniformly across numpy ndarrays,
            # h5py datasets, and zarr v2/v3 arrays without per-backend slicing.
            # TODO: wrap the dataset to parse values on read instead of materializing the whole
            # dataset in memory here. This becomes important for large isodatetime VectorData
            # columns.
            materialized = np.asarray(value).tolist()
            if isinstance(materialized, list):
                return [_parse_isoformat(v) for v in materialized]
            # 0-d array: tolist() returns a Python scalar, not a list.
            return _parse_isoformat(materialized)
        return value

    def __get_sub_builders(self, sub_builders, subspecs, manager, ret, guessed_links=None):
        # index builders by data_type
        builder_dt = dict()
        for g in sub_builders.values():
            dt = manager.get_builder_dt(g)
            ns = manager.get_builder_ns(g)
            if dt is None or ns is None:
                continue
            for parent_dt in manager.namespace_catalog.get_hierarchy(ns, dt):
                builder_dt.setdefault(parent_dt, list()).append(g)
        for subspec in subspecs:
            # first get data type for the spec
            if subspec.data_type_def is not None:
                dt = subspec.data_type_def
            elif subspec.data_type_inc is not None:
                dt = subspec.data_type_inc
            else:
                dt = None
            # use name if we can, otherwise use data_data
            if subspec.name is None:
                matched = builder_dt.get(dt)
                if matched is not None:
                    for b in matched:
                        # skip builders of a subtype of dt; see the matched_spec check in build
                        if manager.get_builder_dt(b) == dt:
                            self.__set_matched_spec(b, subspec)
                    ret[subspec] = self.__flatten(matched, subspec, manager)
            else:
                sub_builder = sub_builders.get(subspec.name)
                if sub_builder is None:
                    continue
                if dt is None or manager.get_builder_dt(sub_builder) == dt:
                    self.__set_matched_spec(sub_builder, subspec)
                if dt is None:
                    # recurse
                    ret.update(self.__get_subspec_values(sub_builder, subspec, manager, guessed_links))
                else:
                    ret[subspec] = manager.construct(sub_builder)

    @staticmethod
    def __set_matched_spec(builder, subspec):
        """Record the matched subspec on the builder if not already set.

        The matcher pairs each sub-builder to one subspec per `__get_subspec_values`
        call, so under normal flows this assigns once. The guard tolerates any
        future read-time path that would otherwise hit the write-once setter.
        """
        if builder.matched_spec is None:
            builder.matched_spec = subspec

    def __flatten(self, sub_builder, subspec, manager):
        tmp = [manager.construct(b) for b in sub_builder]
        if len(tmp) == 1 and not subspec.is_many():
            tmp = tmp[0]
        return tmp

    @docval({'name': 'builder', 'type': (DatasetBuilder, GroupBuilder),
             'doc': 'the builder to construct the AbstractContainer from'},
            {'name': 'manager', 'type': BuildManager, 'doc': 'the BuildManager for this build'},
            {'name': 'parent', 'type': (Proxy, AbstractContainer),
             'doc': 'the parent AbstractContainer/Proxy for the AbstractContainer being built', 'default': None})
    def construct(self, **kwargs):
        ''' Construct an AbstractContainer from the given Builder '''
        builder, manager, parent = getargs('builder', 'manager', 'parent', kwargs)
        cls = manager.get_cls(builder)
        # gather all subspecs
        guessed_links = dict()
        subspecs = self.__get_subspec_values(builder, self.spec, manager, guessed_links)
        # constructor arguments filled with a link found by type instead of by name (see __get_named_link)
        guessed_args = dict()
        # get the constructor argument that each specification corresponds to
        const_args = dict()
        # For Data container classes, we need to populate the data constructor argument since
        # there is no sub-specification that maps to that argument under the default logic
        if issubclass(cls, Data):
            if not isinstance(builder, DatasetBuilder):  # pragma: no cover
                raise ValueError('Can only construct a Data object from a DatasetBuilder - got %s' % type(builder))
            # matched_spec is set by the parent matcher when this builder was paired to a subspec
            # position; fall back to self.spec for top-level / direct-construct callers that bypass it.
            data_spec = builder.matched_spec or self.spec
            const_args['data'] = self.__parse_if_datetime(
                self.__check_ref_resolver(builder.data), data_spec
            )
        for subspec, value in subspecs.items():
            const_arg = self.get_const_arg(subspec)
            if const_arg is not None:
                if isinstance(subspec, BaseStorageSpec) and subspec.is_many():
                    existing_value = const_args.get(const_arg)
                    if isinstance(existing_value, list):
                        value = existing_value + value
                const_args[const_arg] = value
                if subspec in guessed_links:
                    guessed_args[const_arg] = (subspec.name, guessed_links[subspec])
        # build kwargs for the constructor
        kwargs = dict()
        for const_arg in get_docval(cls.__init__):
            argname = const_arg['name']
            override = self.__get_override_carg(argname, builder, manager)
            if override is None:
                # TODO(HDMF 8.0): use None as the constructor argument value. Until then, an override
                # function that returns None falls through to the value built from the file, so
                # overrides that return None to signal "no override" keep working.
                if const_args.get(argname) is not None:
                    warnings.warn(
                        "Override function for constructor argument '%s' returned None, so the value "
                        "built from the file is used. In HDMF 8.0, a None return will set the argument "
                        "to None; return ObjectMapper.NO_OVERRIDE to keep using the built value." % argname,
                        DeprecationWarning, stacklevel=2,
                    )
                override = self.NO_OVERRIDE
            if override is not self.NO_OVERRIDE:
                val = override
            elif argname in const_args:
                val = const_args[argname]
                if argname in guessed_args:
                    spec_name, link_name = guessed_args[argname]
                    # TODO(HDMF 8.0): remove this warning together with the fallback in __get_named_link
                    warnings.warn(
                        "%s '%s' has no link named '%s', so the link '%s', the only unclaimed link whose target "
                        "matches the type of '%s', was used for constructor argument '%s'. Reading a link under "
                        "another name is deprecated and will be removed in HDMF 8.0. Upgrading the extension may "
                        "resolve this. If the extension renamed this link, its ObjectMapper should read the old "
                        "name." % (cls.__name__, builder.name, spec_name, link_name, spec_name, argname),
                        # a FutureWarning, unlike a DeprecationWarning, is shown by default: the warning is
                        # attributed to hdmf, not to the user's code, so a DeprecationWarning would be hidden
                        FutureWarning, stacklevel=2,
                    )
            else:
                continue
            kwargs[argname] = val
        try:
            obj = self.__new_container__(cls, builder.source, parent, builder.attributes.get(self.__spec.id_key()),
                                         **kwargs)
        except Exception as ex:
            msg = 'Could not construct %s object due to: %s' % (cls.__name__, ex)
            raise ConstructError(builder, msg) from ex
        return obj

    def __new_container__(self, cls, container_source, parent, object_id, **kwargs):
        """A wrapper function for ensuring a container gets everything set appropriately"""
        obj = cls.__new__(cls, container_source=container_source, parent=parent, object_id=object_id,
                          in_construct_mode=True)
        # obj has been created and is in construction mode, indicating that the object is being constructed by
        # the automatic construct process during read, rather than by the user
        obj.__init__(**kwargs)
        obj._in_construct_mode = False  # reset to False to indicate that the construction of the object is complete
        return obj

    @docval({'name': 'container', 'type': AbstractContainer,
             'doc': 'the AbstractContainer to get the Builder name for'})
    def get_builder_name(self, **kwargs):
        '''Get the name of a Builder that represents a AbstractContainer'''
        container = getargs('container', kwargs)
        if self.__spec.name is not None:
            ret = self.__spec.name
        else:
            ret = container.name
        return ret
