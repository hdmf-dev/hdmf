"""
Collection of Container classes for interacting with data types related to
the storage and use of dynamic data tables as part of the hdmf-common schema
"""

import re
from collections import OrderedDict
from typing import NamedTuple
from warnings import warn

import numpy as np
import pandas as pd
import itertools

from . import register_class, EXP_NAMESPACE
from ..container import Container, Data
from ..data_utils import DataIO, AbstractDataChunkIterator
from ..utils import (docval, getargs, ExtenderMeta, popargs, pystr, AllowPositional, check_type, is_ragged,
                     _is_collection, _get_length, _unwrap_scalar)
from ..term_set import TermSetWrapper


def _flatten_one_ragged_level(data):
    """Flatten one ragged nesting level with a fast path for numpy arrays."""
    if len(data) == 0:
        return []

    all_entries_are_numpy_arrays = all(isinstance(value, np.ndarray) for value in data)
    if all_entries_are_numpy_arrays:
        return np.concatenate(data)

    return list(itertools.chain.from_iterable(data))


@register_class('VectorData')
class VectorData(Data):
    """
    A n-dimensional dataset representing a column of a DynamicTable.
    If used without an accompanying VectorIndex, first dimension is
    along the rows of the DynamicTable and each step along the first
    dimension is a cell of the larger table. VectorData can also be
    used to represent a ragged array if paired with a VectorIndex.
    This allows for storing arrays of varying length in a single cell
    of the DynamicTable by indexing into this VectorData. The first
    vector is at VectorData[0:VectorIndex(0)+1]. The second vector is at
    VectorData[VectorIndex(0)+1:VectorIndex(1)+1], and so on.
    """

    __fields__ = ("description",)

    @docval({'name': 'name', 'type': str, 'doc': 'the name of this VectorData'},
            {'name': 'description', 'type': str, 'doc': 'a description for this column'},
            {'name': 'data', 'type': ('array_data', 'data'),
             'doc': 'a dataset where the first dimension is a concatenation of multiple vectors', 'default': list()},
            allow_positional=AllowPositional.WARNING)
    def __init__(self, **kwargs):
        description = popargs('description', kwargs)
        super().__init__(**kwargs)
        self.description = description

    @docval({'name': 'val', 'type': None, 'doc': 'the value to add to this column'})
    def add_row(self, **kwargs):
        """Append a data value to this VectorData column"""
        val = getargs('val', kwargs)
        self.append(val)

    def get(self, key, **kwargs):
        """
        Retrieve elements from this VectorData

        :param key: Selection of the elements
        :param kwargs: Ignored
        """
        return super().get(key)

    def extend(self, ar, **kwargs):
        """Add all elements of the iterable arg to the end of this VectorData.

        Each subclass of VectorData should have its own extend method to ensure functionality and efficiency.

        :param arg: The iterable to add to the end of this VectorData
        """
        #################################################################################
        # Each subclass of VectorData should have its own extend method to ensure
        # functionality AND efficiency of the extend operation. However, because currently
        # they do not all have one of these methods, the only way to ensure functionality
        # is with calls to add_row. Because that is inefficient for basic VectorData,
        # this check is added to ensure we always call extend on a basic VectorData.
        if self.__class__.__mro__[0] == VectorData:
            super().extend(ar)
        else:
            for i in ar:
                self.add_row(i, **kwargs)

    def get_meanings(self):
        """Get the MeaningsTable associated with this VectorData column, if one exists.

        Returns:
            MeaningsTable: The MeaningsTable for this column, or None if this column
                is not part of a DynamicTable or has no associated MeaningsTable.
        """
        parent = self.parent
        if parent is None:
            return None
        try:
            return parent.get_meanings_for_column(self.name)
        except (KeyError, AttributeError):
            # AttributeError if parent is not a DynamicTable
            return None


@register_class('VectorIndex')
class VectorIndex(VectorData):
    """
    When paired with a VectorData, this allows for storing arrays of varying
    length in a single cell of the DynamicTable by indexing into this VectorData.
    The first vector is at VectorData[0:VectorIndex(0)+1]. The second vector is at
    VectorData[VectorIndex(0)+1:VectorIndex(1)+1], and so on.
    """

    __fields__ = ("target",)

    @docval({'name': 'name', 'type': str, 'doc': 'the name of this VectorIndex'},
            {'name': 'data', 'type': ('array_data', 'data'),
             'doc': 'a 1D dataset containing indexes that apply to VectorData object'},
            {'name': 'target', 'type': VectorData,
             'doc': 'the target dataset that this index applies to'},
            allow_positional=AllowPositional.WARNING)
    def __init__(self, **kwargs):
        target = popargs('target', kwargs)
        kwargs['description'] = "Index for VectorData '%s'" % target.name
        super().__init__(**kwargs)
        self.target = target
        self.__uint = np.uint8
        self.__maxval = 255
        if isinstance(self.data, (list, np.ndarray)):
            if len(self.data) > 0:
                self.__check_precision(len(self.target))
            # adjust precision for types that we can adjust precision for
            self.__adjust_precision(self.__uint)

    def add_vector(self, arg, **kwargs):
        """
        Add the given data value to the target VectorData and append the corresponding index to this VectorIndex
        :param arg: The data value to be added to self.target
        """
        if isinstance(self.target, VectorIndex):
            for a in arg:
                self.target.add_vector(a)
        else:
            self.target.extend(arg, **kwargs)
        self.append(self.__check_precision(len(self.target)))

    def __check_precision(self, idx):
        """
        Check precision of current dataset and, if necessary, adjust precision to accommodate new value.

        Returns:
            unsigned integer encoding of idx
        """
        if idx > self.__maxval:
            while idx > self.__maxval:
                nbits = (np.log2(self.__maxval + 1) * 2)  # 8->16, 16->32, 32->64
                if nbits == 128:  # pragma: no cover
                    msg = ('Cannot store more than 18446744073709551615 elements in a VectorData. Largest dtype '
                           'allowed for VectorIndex is uint64.')
                    raise ValueError(msg)
                self.__maxval = 2 ** nbits - 1
            self.__uint = np.dtype('uint%d' % nbits).type
            self.__adjust_precision(self.__uint)
        return self.__uint(idx)

    def __adjust_precision(self, uint):
        """
        Adjust precision of data to specified unsigned integer precision.
        """
        if isinstance(self.data, list):
            for i in range(len(self.data)):
                self.data[i] = uint(self.data[i])
        elif isinstance(self.data, np.ndarray):
            # use self._Data__data to work around restriction on resetting self.data
            self._Data__data = self.data.astype(uint)
        else:
            raise ValueError("cannot adjust precision of type %s to %s", (type(self.data), uint))

    def add_row(self, arg, **kwargs):
        """
        Convenience function. Same as :py:func:`add_vector`
        """
        self.add_vector(arg, **kwargs)

    def get_target_data(self):
        """
        Get the final VectorData target, traversing any nested VectorIndex objects.

        For single ragged arrays, this returns self.target (the VectorData).
        For double/multi ragged arrays, this traverses the chain of VectorIndex
        objects to return the final VectorData.
        """
        target = self.target
        while isinstance(target, VectorIndex):
            target = target.target
        return target

    def __get_slice(self, arg):
        start = 0 if arg == 0 else self.data[arg - 1]
        end = self.data[arg]
        return slice(start, end)

    def __getitem_helper(self, arg, **kwargs):
        """
        Internal helper function used by __getitem__ to retrieve a data value from self.target

        :param arg: Integer index into this VectorIndex indicating the element we want to retrieve from the target
        :param kwargs: any additional arguments to *get* method of the self.target VectorData
        :return: Scalar or list of values retrieved
        """
        slices = self.__get_slice(arg)
        return self.target.get(slices, **kwargs)

    def __getitem__(self, arg):
        """
        Select elements in this VectorIndex and retrieve the corresponding data from the self.target VectorData

        :param arg: slice or integer index indicating the elements we want to select in this VectorIndex
        :return: Scalar or list of values retrieved
        """
        return self.get(arg)

    def get(self, arg, **kwargs):
        """
        Select elements in this VectorIndex and retrieve the corresponding data from the self.target VectorData

        :param arg: slice or integer index indicating the elements we want to select in this VectorIndex
        :param kwargs: any additional arguments to *get* method of the self.target VectorData
        :return: Scalar or list of values retrieved
        """
        if np.isscalar(arg):
            return self.__getitem_helper(arg, **kwargs)
        else:
            if isinstance(arg, slice):
                indices = list(range(*arg.indices(_get_length(self.data))))
            else:
                if len(arg) > 0 and isinstance(arg[0], (bool, np.bool_)):
                    arg = np.where(arg)[0]
                indices = arg
            ret = list()
            if len(indices) > 0:
                # Load the entire target table at once to avoid multiple I/O calls
                data = self.target.get(slice(None),  **kwargs)
                slices = [self.__get_slice(i) for i in indices]
                if isinstance(data, pd.DataFrame):
                    ret = [data.iloc[s] for s in slices]
                else:
                    ret = [data[s] for s in slices]
            return ret


@register_class('ElementIdentifiers')
class ElementIdentifiers(Data):
    """
    Data container with a list of unique identifiers for values within a dataset, e.g. rows of a DynamicTable.
    """

    @docval({'name': 'name', 'type': str, 'doc': 'the name of this ElementIdentifiers'},
            {'name': 'data', 'type': ('array_data', 'data'), 'doc': 'a 1D dataset containing integer identifiers',
             'default': list(), 'shape': (None,)},
            allow_positional=AllowPositional.WARNING)
    def __init__(self, **kwargs):
        super().__init__(**kwargs)

    @docval({'name': 'other', 'type': (Data, np.ndarray, list, tuple, int),
             'doc': 'List of ids to search for in this ElementIdentifer object'},
            rtype=np.ndarray,
            returns='Array with the list of indices where the elements in the list where found.'
                    'Note, the elements in the returned list are ordered in increasing index'
                    'of the found elements, rather than in the order in which the elements'
                    'where given for the search. Also the length of the result may be different from the length'
                    'of the input array. E.g., if our ids are [1,2,3] and we are search for [3,1,5] the '
                    'result would be [0,2] and NOT [2,0,None]')
    def __eq__(self, other):
        """
        Given a list of ids return the indices in the ElementIdentifiers array where the indices are found.
        """
        # Determine the ids we want to find
        search_ids = other if not isinstance(other, Data) else other.data
        if isinstance(search_ids, int):
            search_ids = [search_ids]
        # Find all matching locations
        return np.isin(self.data, search_ids).nonzero()[0]

    def _validate_new_data(self, data):
        # NOTE this may not cover all the many AbstractDataChunkIterator edge cases
        if (isinstance(data, AbstractDataChunkIterator) or
                (hasattr(data, "data") and isinstance(data.data, AbstractDataChunkIterator))):
            if not np.issubdtype(data.dtype, np.integer):
                raise ValueError("ElementIdentifiers must contain integers")
        elif _is_collection(data) and _get_length(data):
            self._validate_new_data_element(data[0])

    def _validate_new_data_element(self, arg):
        arg = _unwrap_scalar(arg)
        if not check_type(arg, int):
            raise ValueError("ElementIdentifiers must contain integers")
        super()._validate_new_data_element(arg)


@register_class('DynamicTable')
class DynamicTable(Container):
    r"""
    A column-based table. Columns are defined by the argument *columns*. This argument
    must be a list/tuple of :class:`~hdmf.common.table.VectorData` and :class:`~hdmf.common.table.VectorIndex` objects
    or a list/tuple of dicts containing the keys ``name`` and ``description`` that provide the name and description
    of each column in the table. Additionally, the keys ``index``, ``table``, ``enum`` can be used for specifying
    additional structure to the table columns. Setting the key ``index`` to ``True`` can be used to indicate that the
    :class:`~hdmf.common.table.VectorData` column will store a ragged array (i.e. will be accompanied with a
    :class:`~hdmf.common.table.VectorIndex`). Setting the key ``table`` to ``True`` can be used to indicate that the
    column will store regions to another DynamicTable. Setting the key ``enum`` to ``True`` can be used to indicate
    that the column data will come from a fixed set of values.

    Columns in DynamicTable subclasses can be statically defined by specifying the class attribute *\_\_columns\_\_*,
    rather than specifying them at runtime at the instance level. This is useful for defining a table structure
    that will get reused. The requirements for *\_\_columns\_\_* are the same as the requirements described above
    for specifying table columns with the *columns* argument to the DynamicTable constructor.

    Note: DynamicTable does not use MultiContainerInterface for meanings_tables because MeaningsTable
    is defined later in this module and inherits from DynamicTable, creating a circular reference that
    MultiContainerInterface cannot handle with forward references.
    """

    __fields__ = (
        {'name': 'id', 'child': True},
        {'name': 'columns', 'child': True},
        {'name': 'meanings_tables', 'child': True},
        'colnames',
        'description'
    )

    __columns__ = tuple()

    @ExtenderMeta.pre_init
    def __gather_columns(cls, name, bases, classdict):
        r"""
        Gather columns from the *\_\_columns\_\_* class attribute and add them to the class.

        This classmethod will be called during class declaration in the metaclass to automatically
        include all columns declared in subclasses.
        """
        if not isinstance(cls.__columns__, tuple):
            msg = "'__columns__' must be of type tuple, found %s" % type(cls.__columns__)
            raise TypeError(msg)

        if len(bases) and 'DynamicTable' in globals():
            for item in bases[::-1]: # look for __columns__ in the base classes, closest first
                if issubclass(item, Container):
                    try:
                        if item.__columns__ is not cls.__columns__:
                            new_columns = list(cls.__columns__)
                            new_columns[0:0] = item.__columns__  # prepend superclass columns to new_columns
                            cls.__columns__ = tuple(new_columns)
                            break
                    except AttributeError:   # raises error when "__columns__" is not an attr of item
                        continue

    @docval({'name': 'name', 'type': str, 'doc': 'the name of this table'},
            {'name': 'description', 'type': str, 'doc': 'a description of what is in this table'},
            {'name': 'id', 'type': ('array_data', 'data', ElementIdentifiers), 'doc': 'the identifiers for this table',
             'default': None},
            {'name': 'columns', 'type': (tuple, list), 'doc': 'the columns in this table', 'default': None},
            {'name': 'colnames', 'type': 'array_data',
             'doc': 'the ordered names of the columns in this table. columns must also be provided.',
             'default': None},
            {'name': 'target_tables',
             'doc': ('dict mapping DynamicTableRegion column name to the table that the DTR points to. The column is '
                     'added to the table if it is not already present (i.e., when it is optional).'),
             'type': dict,
             'default': None},
            {'name': 'meanings_tables',
             'doc': ('MeaningsTable objects that provide meanings for values in VectorData columns. '
                     'Each MeaningsTable must have a name of "{column_name}_meanings" where column_name '
                     'is the name of the target column in this DynamicTable. The target column must '
                     'exist in this table.'),
             'type': (tuple, list),
             'default': None},
            allow_positional=AllowPositional.WARNING)
    def __init__(self, **kwargs):  # noqa: C901
        id, columns, desc, colnames = popargs('id', 'columns', 'description', 'colnames', kwargs)
        target_tables = popargs('target_tables', kwargs)
        meanings_tables = popargs('meanings_tables', kwargs)
        super().__init__(**kwargs)
        self.description = desc

        # hold names of optional columns that are defined in __columns__ that are not yet initialized
        # map name to column specification
        self.__uninit_cols = dict()

        # state that keeps the ragged check in add_row O(1) instead of a rescan of the whole column
        self.__ragged_columns = set()                # columns found ragged, which are never checked again
        self.__elements_checked_per_column = dict()  # column name to how many of its elements were checked

        # All tables must have ElementIdentifiers (i.e. a primary key column)
        # Here, we figure out what to do for that
        user_provided_ids = (id is not None)
        if user_provided_ids:
            if not isinstance(id, ElementIdentifiers):
                id = ElementIdentifiers(name='id', data=id)
        else:
            id = ElementIdentifiers(name='id')

        if columns is not None and len(columns) > 0:
            # If columns have been passed in, check them over and process accordingly
            if isinstance(columns[0], dict):
                columns = self.__build_columns(columns)
            elif not all(isinstance(c, VectorData) for c in columns):
                raise ValueError("'columns' must be a list of dict, VectorData, DynamicTableRegion, or VectorIndex")

            all_names = [c.name for c in columns]
            if len(all_names) != len(set(all_names)):
                raise ValueError("'columns' contains columns with duplicate names: %s" % all_names)

            all_targets = [c.target.name for c in columns if isinstance(c, VectorIndex)]
            if len(all_targets) != len(set(all_targets)):
                raise ValueError("'columns' contains index columns with the same target: %s" % all_targets)

            self.__check_columns_against_spec(columns)

            # check column lengths against each other and id length
            # set ids if non-zero cols are provided and ids is empty
            colset = {c.name: c for c in columns}
            for c in columns:  # remove all VectorData objects that have an associated VectorIndex from colset
                if isinstance(c, VectorIndex):
                    if c.target.name in colset:
                        colset.pop(c.target.name)
                    else:
                        raise ValueError("Found VectorIndex '%s' but not its target '%s'" % (c.name, c.target.name))
                elif isinstance(c, EnumData):
                    if c.elements.name in colset:
                        colset.pop(c.elements.name)
                _data = c.data
                if isinstance(_data, DataIO):
                    _data = _data.data
                if isinstance(_data, AbstractDataChunkIterator):
                    colset.pop(c.name, None)
            lens = [len(c) for c in colset.values()]
            all_columns_are_iterators = (len(lens) == 0)

            if not all(i == lens[0] for i in lens):
                raise ValueError("Columns must be the same length")
            # If we have columns given, but all columns are AbstractDataChunkIterator's, then we
            # cannot determine how many elements the id column will need. I.e., in this case the
            # user needs to provide the id's as otherwise we may create an invalid table with an
            # empty Id column but data in the rows. See: https://github.com/hdmf-dev/hdmf/issues/952
            if all_columns_are_iterators and not user_provided_ids:
                raise ValueError("Cannot determine row id's for table. Must provide ids with same length "
                                 "as the columns when all columns are specified via DataChunkIterator objects.")
            # If we have columns with a known length but the length (i.e., number of rows)
            # does not match the number of id's then initialize the id's
            if not all_columns_are_iterators and lens[0] != len(id):
                if user_provided_ids and len(id) > 0:
                    raise ValueError("Must provide same number of ids as length of columns")
                else:  # set ids to: 0 to length of columns - 1
                    id.data.extend(range(lens[0]))

        self.id = id

        # NOTE: self.colnames and self.columns are always tuples
        # if kwarg colnames is an h5dataset, self.colnames is still a tuple
        if colnames is None or len(colnames) == 0:
            if columns is None:
                # make placeholder for columns if nothing was given
                self.colnames = tuple()
                self.columns = tuple()
            else:
                # Figure out column names if columns were given
                tmp = OrderedDict()
                skip = set()
                for col in columns:
                    if col.name in skip:
                        continue
                    if isinstance(col, VectorIndex):
                        continue
                    if isinstance(col, EnumData):
                        skip.add(col.elements.name)
                        tmp.pop(col.elements.name, None)
                    tmp[col.name] = None
                self.colnames = tuple(tmp)
                self.columns = tuple(columns)
        else:
            # Calculate the order of column names
            if columns is None:
                raise ValueError("Must supply 'columns' if specifying 'colnames'")
            else:
                # order the columns according to the column names, which does not include indices
                self.colnames = tuple(pystr(c) for c in colnames)
                col_dict = {col.name: col for col in columns}
                # map from vectordata name to list of vectorindex objects where target of last vectorindex is vectordata
                indices = dict()
                # determine which columns are indexed by another column
                for col in columns:
                    if isinstance(col, VectorIndex):
                        # loop through nested indices to get to non-index column
                        tmp_indices = [col]
                        curr_col = col
                        while isinstance(curr_col.target, VectorIndex):
                            curr_col = curr_col.target
                            tmp_indices.append(curr_col)
                        # make sure the indices values has the full index chain, so replace existing value if it is
                        # shorter
                        if len(tmp_indices) > len(indices.get(curr_col.target.name, [])):
                            indices[curr_col.target.name] = tmp_indices
                    elif isinstance(col, EnumData):
                        # EnumData is the indexing column, so it should go first
                        if col.name not in indices:
                            indices[col.name] = [col]            # EnumData is the indexing object
                            col_dict[col.name] = col.elements    # EnumData.elements is the column with values
                    else:
                        if col.name in indices:
                            continue
                        indices[col.name] = []
                # put columns in order of colnames, with indices before the target vectordata
                tmp = []
                for name in self.colnames:
                    tmp.extend(indices[name])
                    tmp.append(col_dict[name])
                self.columns = tuple(tmp)

        # to make generating DataFrames and Series easier
        col_dict = dict()
        self.__indices = dict()
        for col in self.columns:
            if isinstance(col, VectorIndex):
                # if index has already been added because it is part of a nested index chain, ignore this column
                if col.name in self.__indices:
                    continue
                self.__indices[col.name] = col

                # loop through nested indices to get to non-index column
                curr_col = col
                self.__set_table_attr(curr_col)
                while isinstance(curr_col.target, VectorIndex):
                    curr_col = curr_col.target
                    # check if index has been added. if not, add it
                    if not hasattr(self, curr_col.name):
                        self.__set_table_attr(curr_col)
                        self.__indices[curr_col.name] = col

                # use target vectordata name at end of indexing chain as key to get to the top level index
                col_dict[curr_col.target.name] = col
                if not hasattr(self, curr_col.target.name):
                    self.__set_table_attr(curr_col.target)
            else:    # this is a regular VectorData or EnumData
                # if we added this column using its index, ignore this column
                if col.name in col_dict:
                    continue
                else:
                    col_dict[col.name] = col
                    self.__set_table_attr(col)

        self.__df_cols = [self.id] + [col_dict[name] for name in self.colnames]

        # self.__colids maps the column name to an index starting at 1
        self.__colids = {name: i + 1 for i, name in enumerate(self.colnames)}
        self._init_class_columns()

        if target_tables:
            self._set_dtr_targets(target_tables)

        # Initialize meanings_tables via setter
        self.meanings_tables = meanings_tables

    @property
    def meanings_tables(self):
        """Get the dict of MeaningsTable objects in this DynamicTable."""
        return self.__meanings_tables

    @meanings_tables.setter
    @docval({'name': 'val', 'type': (tuple, list), 'doc': 'The MeaningsTable objects to set', 'default': None})
    def meanings_tables(self, val):
        """Set the MeaningsTable objects in this DynamicTable."""
        self.__meanings_tables = dict()
        if val is not None:
            for mt in val:
                self.add_meanings_table(mt)

    @docval({'name': 'meanings_table', 'type': 'MeaningsTable',
             'doc': 'The MeaningsTable to add. Its name must be "{column_name}_meanings" where '
                    'column_name is the name of a column in this DynamicTable.'})
    def add_meanings_table(self, **kwargs):
        """Add a MeaningsTable to this DynamicTable."""
        meanings_table = getargs('meanings_table', kwargs)
        if meanings_table.name in self.__meanings_tables:
            raise ValueError(f"MeaningsTable '{meanings_table.name}' already exists in this DynamicTable")
        # Check that the target is a column of this DynamicTable
        target_name = meanings_table.target.name
        if target_name not in self:
            raise ValueError(f"MeaningsTable target '{target_name}' is not a column in DynamicTable '{self.name}'")
        if not isinstance(meanings_table.parent, Container):
            meanings_table.parent = self
        else:
            self.set_modified()
        self.__meanings_tables[meanings_table.name] = meanings_table

    @docval({'name': 'name', 'type': str,
             'doc': 'The name of the MeaningsTable to get.'},
            returns='the MeaningsTable with the given name', rtype='MeaningsTable')
    def get_meanings_table(self, **kwargs):
        """Get a MeaningsTable from this DynamicTable by name."""
        name = getargs('name', kwargs)
        if name not in self.__meanings_tables:
            raise KeyError(f"MeaningsTable '{name}' not found in DynamicTable '{self.name}'")
        return self.__meanings_tables[name]

    @docval({'name': 'col_name', 'type': str,
             'doc': 'The name of the column to get the MeaningsTable for.'},
            returns="the MeaningsTable for the given column, or None if the column has no MeaningsTable",
            rtype='MeaningsTable')
    def get_meanings_for_column(self, **kwargs):
        """Get the MeaningsTable for a column in this DynamicTable.

        Return None if the column exists but has no MeaningsTable. Raise KeyError if the column
        does not exist in this DynamicTable.
        """
        col_name = getargs('col_name', kwargs)
        if col_name not in self:
            raise KeyError(f"Column '{col_name}' not found in DynamicTable '{self.name}'")
        return self.__meanings_tables.get(f"{col_name}_meanings")

    def __set_table_attr(self, col):
        if hasattr(self, col.name) and col.name not in self.__uninit_cols:
            msg = ("An attribute '%s' already exists on %s '%s' so this column cannot be accessed as an attribute, "
                   "e.g., table.%s; it can only be accessed using other methods, e.g., table['%s']."
                   % (col.name, self.__class__.__name__, self.name, col.name, col.name))
            warn(msg, stacklevel=2)
        else:
            setattr(self, col.name, col)

    __reserved_colspec_keys = ['name', 'description', 'index', 'table', 'required', 'class']

    @classmethod
    def _get_spec_column_class(cls, colspec):
        """Return the column class required by a ``__columns__`` entry, or None if it is unconstrained."""
        col_cls = colspec.get('class')
        if col_cls is not None:
            return col_cls
        if colspec.get('table', False):
            return DynamicTableRegion
        if colspec.get('enum', False):
            return EnumData
        return None

    def __check_columns_against_spec(self, columns):
        """
        Warn for each column passed to the constructor whose class conflicts with __columns__.

        A column whose name matches a predefined column but whose class is not the class
        required by the spec (or a subclass of it) cannot be written validly, so the mismatch
        is reported here instead of being silently accepted. A VectorData passed with the name
        of a predefined table region column is one such case.
        """
        spec_by_name = {colspec['name']: colspec for colspec in self.__columns__}
        for column in columns:
            colspec = spec_by_name.get(column.name)
            if colspec is None:
                continue
            spec_col_cls = self._get_spec_column_class(colspec)
            if spec_col_cls is not None and not isinstance(column, spec_col_cls):
                msg = ("Column '%s' is predefined in %s with class=%s which does not match the class %s of the "
                       "column passed in the 'columns' argument. "
                       "Please ensure the new column complies with the spec. "
                       "This will raise an error in a future version of HDMF."
                       % (column.name, self.__class__.__name__, spec_col_cls, type(column)))
                warn(msg, stacklevel=4)

    def _init_class_columns(self):
        """
        Process all predefined columns specified in class variable __columns__.
        Optional columns are not tracked but not added.
        """
        for col in self.__columns__:
            if col['name'] not in self.__colids:  # if column has not been added in __init__
                if col.get('required', False):
                    self.add_column(name=col['name'],
                                    description=col['description'],
                                    index=col.get('index', False),
                                    table=col.get('table', False),
                                    col_cls=col.get('class'),
                                    # Pass through extra kwargs for add_column that subclasses may have added
                                    **{k: col[k] for k in col.keys()
                                       if k not in DynamicTable.__reserved_colspec_keys})
                else:
                    # track the not yet initialized optional predefined columns
                    self.__uninit_cols[col['name']] = col

                    # set the table attributes for not yet init optional predefined columns
                    setattr(self, col['name'], None)
                    index = col.get('index', False)
                    if index is not False:
                        if index is True:
                            index = 1
                        if isinstance(index, int):
                            assert index > 0, ValueError("integer index value must be greater than 0")
                            index_name = col['name']
                            for i in range(index):
                                index_name = index_name + '_index'
                                self.__uninit_cols[index_name] = col
                                setattr(self, index_name, None)
                    if col.get('enum', False):
                        self.__uninit_cols[col['name'] + '_elements'] = col
                        setattr(self, col['name'] + '_elements', None)

    def _set_dtr_targets(self, target_tables: dict):
        """Set the target tables for DynamicTableRegion columns.

        If a column is not yet initialized, it is initialized with the target table.
        """
        for colname, table in target_tables.items():
            if colname not in self:  # column has not yet been added (it is optional)
                column_conf = None
                for conf in self.__columns__:
                    if conf['name'] == colname:
                        column_conf = conf
                        break
                if column_conf is None:
                    raise ValueError("'%s' is not the name of a predefined column of table %s."
                                        % (colname, self))
                if not column_conf.get('table', False):
                    raise ValueError("Column '%s' must be a DynamicTableRegion to have a target table."
                                        % colname)
                self.add_column(
                    name=column_conf['name'],
                    description=column_conf['description'],
                    index=column_conf.get('index', False),
                    table=True,
                    col_cls=column_conf.get('class'),
                )
            if isinstance(self[colname], VectorIndex):
                col = self[colname].target
            else:
                col = self[colname]
            if not isinstance(col, DynamicTableRegion):
                raise ValueError("Column '%s' must be a DynamicTableRegion to have a target table." % colname)
            # if columns are passed in, then the "table" attribute may have already been set
            if col.table is not None and col.table is not table:
                raise ValueError("Column '%s' already has a target table that is not the passed table." % colname)
            if col.table is None:
                col.table = table

    @staticmethod
    def __build_columns(columns, df=None):
        """
        Build column objects according to specifications
        """
        tmp = list()
        for d in columns:
            name = d['name']
            desc = d.get('description', 'no description')
            col_cls = d.get('class', VectorData)
            data = None
            if df is not None:
                data = list(df[name].values)
            index = d.get('index', False)
            if index is not False:
                if isinstance(index, int) and index > 1:
                    raise ValueError('Creating nested index columns using this method is not yet supported. Use '
                                     'add_column or define the columns using __columns__ instead.')
                index_data = None
                if data is not None:
                    index_data = [len(data[0])]
                    for i in range(1, len(data)):
                        index_data.append(len(data[i]) + index_data[i - 1])
                    # assume data came in through a DataFrame, so we need
                    # to concatenate it
                    tmp_data = list()
                    for d in data:
                        tmp_data.extend(d)
                    data = tmp_data
                vdata = col_cls(name=name, description=desc, data=data)
                vindex = VectorIndex(name="%s_index" % name, data=index_data, target=vdata)
                tmp.append(vindex)
                tmp.append(vdata)
            elif d.get('enum', False):
                # EnumData is the indexing column, so it should go first
                if data is not None:
                    elements, data = np.unique(data, return_inverse=True)
                    tmp.append(EnumData(name=name, description=desc, data=data, elements=elements))
                else:
                    tmp.append(EnumData(name=name, description=desc, data=data))
                # EnumData handles constructing the VectorData object that contains EnumData.elements
                # --> use this functionality (rather than creating here) for consistency and less code/complexity
                tmp.append(tmp[-1].elements)
            else:
                if data is None:
                    data = list()
                if d.get('table', False):
                    col_cls = DynamicTableRegion
                tmp.append(col_cls(name=name, description=desc, data=data))
        return tmp

    def __len__(self):
        """Number of rows in the table"""
        return len(self.id)

    def _validate_new_row(self, data: dict):
        """Validate a row of new data to be added."""
        bad_data = []
        for colname, colnum in self.__colids.items():
            if colname not in data:
                raise ValueError("column '%s' missing" % colname)
            col = self.__df_cols[colnum]
            if isinstance(col, VectorIndex):
                continue
            else:
                if isinstance(col.data, TermSetWrapper):
                    if col.data.termset.validate(term=data[colname]):
                        continue
                    else:
                        bad_data.append(data[colname])

        if len(bad_data)!=0:
            msg = ('"%s" is not in the term set.' % ', '.join([str(item) for item in bad_data]))
            raise ValueError(msg)

    def _add_extra_predefined_columns(self, data: dict):
        """Add columns that are predefined, have not been added, and are present in the new row data.
        Also check to see if all extra row data keys have corresponding columns in the table.
        """
        extra_columns = set(list(data.keys())) - set(list(self.__colids.keys()))

        if extra_columns:
            for col in self.__columns__:
                if col['name'] in extra_columns:
                    if data[col['name']] is not None:
                        self.add_column(col['name'], col['description'],
                                        index=col.get('index', False),
                                        table=col.get('table', False),
                                        enum=col.get('enum', False),
                                        col_cls=col.get('class'),
                                        # Pass through extra keyword arguments for add_column that
                                        # subclasses may have added
                                        **{k: col[k] for k in col.keys()
                                           if k not in DynamicTable.__reserved_colspec_keys})
                    extra_columns.remove(col['name'])

        if extra_columns:
            raise ValueError(
                '\n'.join([
                    'row data keys don\'t match available columns',
                    'you supplied {} extra keys: {}'.format(len(extra_columns), extra_columns),
                ])
            )

    @docval({'name': 'data', 'type': dict, 'doc': 'the data to put in this row', 'default': None},
            {'name': 'id', 'type': int, 'doc': 'the ID for the row', 'default': None},
            {'name': 'enforce_unique_id', 'type': bool, 'doc': 'enforce that the id in the table must be unique',
             'default': False},
            {'name': 'check_ragged', 'type': bool, 'default': True,
             'doc': ('whether or not to check for ragged arrays when adding data to the table. '
                     'Set to False to skip the check.')},
            allow_extra=True)
    def add_row(self, **kwargs):
        """
        Add a row to the table. If *id* is not provided, it will auto-increment.
        """
        data, row_id, enforce_unique_id, check_ragged = popargs('data', 'id', 'enforce_unique_id', 'check_ragged',
                                                                kwargs)
        data = data if data is not None else kwargs

        self._validate_new_row(data)
        self._add_extra_predefined_columns(data)


        if row_id is None:
            row_id = data.pop('id', None)
        if row_id is None:
            row_id = len(self)
        if enforce_unique_id:
            if row_id in self.id:
                raise ValueError("id %i already in the table" % row_id)
        self.id.append(row_id)

        for colname, colnum in self.__colids.items():
            if colname not in data:
                raise ValueError("column '%s' missing" % colname)
            col = self.__df_cols[colnum]
            if isinstance(col, VectorIndex):
                col.add_vector(data[colname])
            else:
                col.add_row(data[colname])
                if check_ragged and self.__becomes_ragged(colname, col):
                    warn(("Data has elements with different lengths and therefore cannot be coerced into an "
                          "N-dimensional array. Use the 'index' argument when creating a column to add rows "
                          "with different lengths."),
                         stacklevel=3)

    def __becomes_ragged(self, colname, col):
        """
        Whether the value just appended is the one that makes this column ragged.

        A column is warned about once, on the row that makes it ragged: a ragged column never becomes
        unragged, so the same message on every later row carries no new information. ``is_ragged``
        answers that question by scanning the whole column, which costs O(rows) per row and makes
        filling a table quadratic. Every element the check has already seen has the same length as the
        first element and is not ragged within itself, so the appended value makes the column ragged
        exactly when it differs from the first element, which is what this compares. The count of
        elements seen guards that invariant: when the column grew by anything other than this one
        append, such as a row added with ``check_ragged=False``, the column is rescanned in full once.
        The count tracks length, so it does not detect elements swapped in place by code that reaches
        into ``col.data`` directly.
        """
        data = col.data
        if colname in self.__ragged_columns or not isinstance(data, (list, tuple)):
            return False  # is_ragged is False for anything that is not a list or a tuple
        checked = self.__elements_checked_per_column.get(colname, 0)
        self.__elements_checked_per_column[colname] = len(data)
        if len(data) != checked + 1:
            ragged = is_ragged(data)  # data did not get here through a single append, so rescan it once
        else:
            ragged = is_ragged([data[0], data[-1]])
        if ragged:
            self.__ragged_columns.add(colname)
        return ragged

    def __eq__(self, other):
        """Compare if the two DynamicTables contain the same data.

        First this returns False if the other DynamicTable has a different name or
        description. Then, this table and the other table are converted to pandas
        dataframes and the equality of the two tables is returned.

        :param other: DynamicTable to compare to

        :return: Bool indicating whether the two DynamicTables contain the same data
        """
        if other is self:
            return True
        if not isinstance(other, DynamicTable):
            return False
        if self.name != other.name or self.description != other.description:
            return False
        return self.to_dataframe().equals(other.to_dataframe())

    @docval({'name': 'name', 'type': str, 'doc': 'the name of this VectorData'},
            {'name': 'description', 'type': str, 'doc': 'a description for this column'},
            {'name': 'data', 'type': ('array_data', 'data'),
             'doc': 'a dataset where the first dimension is a concatenation of multiple vectors', 'default': list()},
            {'name': 'table', 'type': (bool, 'DynamicTable'),
             'doc': 'whether or not this is a table region or the table the region applies to', 'default': False},
            {'name': 'index', 'type': (bool, VectorIndex, 'array_data', int),
             'doc': '        * ``False`` (default): do not generate a VectorIndex\n\n'
                    '        * ``True``: generate one empty VectorIndex \n\n'
                    '        * ``VectorIndex``: Use the supplied VectorIndex \n\n'
                    '        * array-like of ints: Create a VectorIndex and use these values as the data \n\n'
                    '        * ``int``: Recursively create `n` VectorIndex objects for a multi-ragged array \n',
             'default': False},
            {'name': 'enum', 'type': (bool, 'array_data'), 'default': False,
             'doc': ('whether or not this column contains data from a fixed set of elements')},
            {'name': 'col_cls', 'type': type, 'default': None,
             'doc': ('class to use to represent the column data. If table=True, this field is ignored and a '
                     'DynamicTableRegion object is used. If enum=True, this field is ignored and a EnumData '
                     'object is used.')},
            {'name': 'check_ragged', 'type': bool, 'default': True,
             'doc': ('whether or not to check for ragged arrays when adding data to the table. '
                     'Set to False to avoid checking every element if performance issues occur.')},
            allow_extra=True)
    def add_column(self, **kwargs):  # noqa: C901
        """
        Add a column to this table.

        If data is provided, it must contain the same number of rows as the current state of the table.

        Extra keyword arguments will be passed to the constructor of the column class ("col_cls").

        :raises ValueError: if the column has already been added to the table
        """
        name, data = getargs('name', 'data', kwargs)
        index, table, enum, col_cls, check_ragged = popargs('index', 'table', 'enum', 'col_cls', 'check_ragged', kwargs)

        if isinstance(index, VectorIndex):
            msg = "Passing a VectorIndex may lead to unexpected behavior. This functionality is not supported."
            raise ValueError(msg)

        if name in self.__colids:  # column has already been added
            msg = "column '%s' already exists in %s '%s'" % (name, self.__class__.__name__, self.name)
            raise ValueError(msg)

        if name in self.__uninit_cols:  # column is a predefined optional column from the spec
            # check the given values against the predefined optional column spec. if they do not match, raise a warning
            # and ignore the given arguments. users should not be able to override these values
            table_bool = table or not isinstance(table, bool)
            spec_table = self.__uninit_cols[name].get('table', False)
            if table_bool != spec_table:
                msg = ("Column '%s' is predefined in %s with table=%s which does not match the entered "
                       "table argument. The predefined table spec will be ignored. "
                       "Please ensure the new column complies with the spec. "
                       "This will raise an error in a future version of HDMF."
                       % (name, self.__class__.__name__, spec_table))
                warn(msg, stacklevel=3)

            index_bool = index or not isinstance(index, bool)
            spec_index = self.__uninit_cols[name].get('index', False)
            if index_bool != spec_index:
                msg = ("Column '%s' is predefined in %s with index=%s which does not match the entered "
                       "index argument. The predefined index spec will be ignored. "
                       "Please ensure the new column complies with the spec. "
                       "This will raise an error in a future version of HDMF."
                       % (name, self.__class__.__name__, spec_index))
                warn(msg, stacklevel=3)

        ckwargs = dict(kwargs)

        # Add table if it's been specified
        if table and enum:
            raise ValueError("column '%s' cannot be both a table region "
                             "and come from an enumerable set of elements" % name)
        # Update col_cls if table is specified
        if table is not False:
            if col_cls is None:
                 col_cls = DynamicTableRegion
            if isinstance(table, DynamicTable):
                ckwargs['table'] = table
        # Update col_cls if enum is specified
        if enum is not False:
            if col_cls is None:
                col_cls = EnumData
            if isinstance(enum, (list, tuple, np.ndarray, VectorData)):
                ckwargs['elements'] = enum

        # Use the class from the predefined column spec when the caller did not specify one, so that a
        # predefined typed column is not silently created as a plain VectorData
        spec_col_cls = self.__uninit_cols[name].get('class') if name in self.__uninit_cols else None
        if col_cls is None and spec_col_cls is not None:
            col_cls = spec_col_cls

        # Update col_cls to the default VectorData if col_cls is None
        if col_cls is None:
            col_cls = VectorData

        if name in self.__uninit_cols:  # column is a predefined optional column from the spec
            # check the given values against the predefined optional column spec. if they do not match, raise a warning
            # and ignore the given arguments. users should not be able to override these values
            if spec_col_cls is not None and col_cls != spec_col_cls:
                msg = ("Column '%s' is predefined in %s with class=%s which does not match the entered "
                       "col_cls argument. The predefined class spec will be ignored. "
                       "Please ensure the new column complies with the spec. "
                       "This will raise an error in a future version of HDMF."
                       % (name, self.__class__.__name__, spec_col_cls))
                warn(msg, stacklevel=2)

        # If the user provided a list of lists that needs to be indexed, then we now need to flatten the data
        # We can only create the index actual VectorIndex once we have the VectorData column so we compute
        # the index and flatten the data here and then create the VectorIndex later from create_vector_index
        # once we have created the column
        create_vector_index = None
        if ckwargs.get('data', None) is not None:

            # if no index was provided, check that data is not ragged
            if index is False and check_ragged and is_ragged(data):
                warn(("Data has elements with different lengths and therefore cannot be coerced into an "
                      "N-dimensional array. Use the 'index' argument when adding a column of data with "
                      "different lengths."),
                     stacklevel=3)

            # Check that we are asked to create an index
            if (isinstance(index, bool) or isinstance(index, int)) and index > 0 and _get_length(data) > 0:
                # Iteratively flatten the data we use for the column based on the depth of the index to generate.
                # Also, for each level compute the data for the VectorIndex for that level
                flatten_data = data
                create_vector_index = []
                for i in range(index):
                    try:
                        create_vector_index.append(np.cumsum([len(c) for c in flatten_data]).tolist())
                    except TypeError as e:
                        raise ValueError("Cannot automatically construct VectorIndex for nested array. "
                                         "Invalid data array element found.") from e
                    flatten_data = _flatten_one_ragged_level(flatten_data)
                # if our data still is an array (e.g., a list or numpy array) then warn that the index parameter
                # may be incorrect.
                if len(flatten_data) > 0 and isinstance(flatten_data[0], (np.ndarray, list, tuple)):
                    raise ValueError("Cannot automatically construct VectorIndex for nested array. "
                                     "Column data contains arrays as cell values. Please check the 'data' and 'index' "
                                     "parameters. 'index=%s' may be too small for the given data." % str(index))
                # overwrite the data to be used for the VectorData column with the flattened data
                ckwargs['data'] = flatten_data

        # Create the VectorData column
        col = col_cls(**ckwargs)
        col.parent = self
        columns = [col]
        self.__set_table_attr(col)
        if col in self.__uninit_cols:
            self.__uninit_cols.pop(col)

        if issubclass(col_cls, EnumData):
            columns.append(col.elements)
            col.elements.parent = self

        # Add index if it's been specified
        if index is not False:
            if isinstance(index, VectorIndex):
                col_index = index
                self.__add_column_index_helper(col_index)
            elif isinstance(index, bool):
                # create empty index for empty column
                if create_vector_index is None:
                    assert len(col) == 0, ValueError("cannot pass empty index with non-empty data to index")
                    col_index = VectorIndex(name=name + "_index", data=list(), target=col)
                # create single-level VectorIndex from the data based on the create_vector_index we computed earlier
                else:
                    col_index = VectorIndex(name=name + "_index", data=create_vector_index[0], target=col)
                # add the column with the index
                self.__add_column_index_helper(col_index)
            elif isinstance(index, int):
                if create_vector_index is None:
                    assert index > 0, ValueError("integer index value must be greater than 0")
                    assert len(col) == 0, ValueError("cannot pass empty index with non-empty data to index")
                    index_name = name
                    for i in range(index):
                        index_name = index_name + "_index"
                        col_index = VectorIndex(name=index_name, data=list(), target=col)
                        self.__add_column_index_helper(col_index)
                        if i < index - 1:
                            columns.insert(0, col_index)
                            col = col_index
                # Create the nested VectorIndex from the create_vector_index we computed above
                else:
                    index_name = name
                    for i in range(index):
                        index_name = index_name + "_index"
                        col_index = VectorIndex(name=index_name, data=create_vector_index[-(i+1)], target=col)
                        self.__add_column_index_helper(col_index)
                        if i < index - 1:
                            columns.insert(0, col_index)
                            col = col_index
            else:  # make VectorIndex with supplied data
                assert len(col) > 0, ValueError("cannot pass non-empty index with empty data to index")
                col_index = VectorIndex(name=name + "_index", data=index, target=col)
                self.__add_column_index_helper(col_index)
            columns.insert(0, col_index)
            col = col_index

        if len(col) != len(self.id):
            raise ValueError("column must have the same number of rows as 'id'")
        self.__colids[name] = len(self.__df_cols)
        self.fields['colnames'] = tuple(list(self.colnames) + [name])
        self.fields['columns'] = tuple(list(self.columns) + columns)
        self.__df_cols.append(col)

    def __add_column_index_helper(self, col_index):
        if not isinstance(col_index.parent, Container):
            col_index.parent = self
        # else, the ObjectMapper will create a link from self (parent) to col_index (child with existing parent)
        self.__indices[col_index.name] = col_index
        self.__set_table_attr(col_index)
        if col_index in self.__uninit_cols:
            self.__uninit_cols.pop(col_index)

    @docval({'name': 'name', 'type': str, 'doc': 'the name of the DynamicTableRegion object'},
            {'name': 'region', 'type': (slice, list, tuple), 'doc': 'the indices of the table'},
            {'name': 'description', 'type': str, 'doc': 'a brief description of what the region is'})
    def create_region(self, **kwargs):
        """
        Create a DynamicTableRegion selecting a region (i.e., rows) in this DynamicTable.

        :raises: IndexError if the provided region contains invalid indices

        """
        region = getargs('region', kwargs)
        if isinstance(region, slice):
            if (region.start is not None and region.start < 0) or (region.stop is not None and region.stop > len(self)):
                msg = 'region slice %s is out of range for this DynamicTable of length %d' % (str(region), len(self))
                raise IndexError(msg)
            region = list(range(*region.indices(len(self))))
        desc = getargs('description', kwargs)
        name = getargs('name', kwargs)
        return DynamicTableRegion(name=name, data=region, description=desc, table=self)

    def __getitem__(self, key):
        ret = self.get(key)
        if ret is None:
            raise KeyError(key)
        return ret

    def get(self, key, default=None, df=True, index=True, **kwargs):
        """Select a subset from the table.

        If the table includes a DynamicTableRegion column, then by default,
        the index/indices of the DynamicTableRegion will be returned. If ``df=True`` and ``index=False``,
        then the returned pandas DataFrame will contain a nested DataFrame in each row of the
        DynamicTableRegion column. If ``df=False`` and ``index=True``, then a list of lists will be returned
        where the list containing the DynamicTableRegion column contains the indices of the DynamicTableRegion.
        Note that in this case, the DynamicTable referenced by the DynamicTableRegion can be accessed through
        the ``table`` attribute of the DynamicTableRegion object. ``df=False`` and ``index=False`` is
        not yet supported.

        :param key: Key defining which elements of the table to select. This may be one of the following:

            1) string with the name of the column to select
            2) a tuple consisting of (int, str) where the int selects the row and the string identifies the
               column to select by name
            3) int, list of ints, array, or slice selecting a set of full rows in the table. If an int is used, then
               scalars are returned for each column that has a single value. If a list, array, or slice is used and
               df=False, then lists are returned for each column, even if the list, array, or slice resolves to a
               single row.

        :return: 1) If key is a string, then return the VectorData object representing the column with the string name
                 2) If key is a tuple of (int, str), then return the scalar value of the selected cell
                 3) If key is an int, list, np.ndarray, or slice, then return pandas.DataFrame or lists
                    consisting of one or more rows

        :raises: KeyError
        """
        ret = None
        if not df and not index:
            # returning nested lists of lists for DTRs and ragged DTRs is complicated and not yet supported
            raise ValueError('DynamicTable.get() with df=False and index=False is not yet supported.')
        if isinstance(key, tuple):
            # index by row and column --> return specific cell
            arg1 = key[0]
            arg2 = key[1]
            if isinstance(arg2, str):
                arg2 = self.__colids[arg2]
            ret = self.__df_cols[arg2][arg1]
        elif isinstance(key, str):
            # index by one string --> return column
            if key == 'id':
                return self.id
            elif key in self.__colids:
                ret = self.__df_cols[self.__colids[key]]
            elif key in self.__indices:
                ret = self.__indices[key]
            else:
                return default
        else:
            # index by int, list, np.ndarray, or slice -->
            # return pandas Dataframe or lists consisting of one or more rows
            sel = self.__get_selection_as_dict(key, df, index, **kwargs)
            if df:
                # reformat objects to fit into a pandas DataFrame
                if np.isscalar(key):
                    ret = self.__get_selection_as_df_single_row(sel)
                else:
                    ret = self.__get_selection_as_df(sel)
            else:
                ret = list(sel.values())

        return ret

    def __get_selection_as_dict(self, arg, df, index, exclude=None, **kwargs):
        """Return a dict mapping column names to values (lists/arrays or dataframes) for the given selection.
        Uses each column's get() method, passing kwargs as necessary.

        :param arg: key passed to get() to return one or more rows
        :type arg: int, list, np.ndarray, or slice
        """
        if not (np.issubdtype(type(arg), np.integer) or isinstance(arg, (slice, list, np.ndarray))):
            raise KeyError("Key type not supported by DynamicTable %s" % str(type(arg)))
        if isinstance(arg, np.ndarray) and arg.ndim != 1:
            raise ValueError("Cannot index DynamicTable with multiple dimensions")
        if exclude is None:
            exclude = set([])
        ret = OrderedDict()
        try:
            # index with a python slice or single int to select one or multiple rows
            ret['id'] = self.id[arg]
            for name in self.colnames:
                if name in exclude:
                    continue
                col = self.__df_cols[self.__colids[name]]
                if index and (isinstance(col, DynamicTableRegion) or
                              (isinstance(col, VectorIndex) and isinstance(col.target, DynamicTableRegion))):
                    # return indices (in list, array, etc.) for DTR and ragged DTR
                    ret[name] = col.get(arg, df=False, index=True, **kwargs)
                else:
                    ret[name] = col.get(arg, df=df, index=index, **kwargs)
            return ret
        # if index is out of range, different errors can be generated depending on the dtype of the column
        # but despite the differences, raise an IndexError from that error
        except IndexError as ie:
            x = re.match(r"^Index \((.*)\) out of range for \(.*\)$", str(ie))
            if x:
                msg = ("Row index %s out of range for %s '%s' (length %d)."
                       % (x.groups()[0], self.__class__.__name__, self.name, len(self)))
                raise IndexError(msg)
            elif str(ie) == 'list index out of range':
                msg = ("Row index out of range for %s '%s' (length %d)."
                       % (self.__class__.__name__, self.name, len(self)))
                raise IndexError(msg) from ie
            else:  # pragma: no cover
                raise ie

    def __get_selection_as_df_single_row(self, coldata):
        """Return a pandas dataframe for the given row and columns with the id column as the index.

        This is a special case of __get_selection_as_df where a single row was requested.

        :param coldata: dict mapping column names to values (list/arrays or dataframes)
        :type coldata: dict
        """
        id_index_orig = coldata.pop('id')
        id_index = [id_index_orig]
        df_input = OrderedDict()
        for k in coldata:  # for each column
            if isinstance(coldata[k], (np.ndarray, list, tuple, pd.DataFrame)):
                # wrap in a list because coldata[k] may be an array/list/tuple with multiple elements (ragged or
                # multi-dim column) and pandas needs to have one element per index row (=1 in this case)
                df_input[k] = [coldata[k]]
            else:  # scalar, don't wrap
                df_input[k] = coldata[k]
        ret = pd.DataFrame(df_input, index=pd.Index(name=self.id.name, data=id_index, dtype=np.int64))
        ret.name = self.name
        return ret

    def __get_selection_as_df(self, coldata):
        """Return a pandas dataframe for the given rows and columns with the id column as the index.

        This is used when multiple row indices are selected (or a list/array/slice of a single index is passed to get).
        __get_selection_as_df_single_row should be used if a single index is passed to get.

        :param coldata: dict mapping column names to values (list/arrays or dataframes)
        :type coldata: dict
        """
        id_index = coldata.pop('id')
        df_input = OrderedDict()
        for k in coldata:  # for each column
            if isinstance(coldata[k], np.ndarray) and coldata[k].ndim > 1:
                df_input[k] = list(coldata[k])  # convert multi-dim array to list of inner arrays
            elif isinstance(coldata[k], pd.DataFrame):
                # multiple rows were selected and collapsed into a dataframe
                # split up the rows of the df into a list of dataframes, one per row
                # TODO make this more efficient
                df_input[k] = [coldata[k].iloc[[i]] for i in range(len(coldata[k]))]
            else:
                df_input[k] = coldata[k]
        ret = pd.DataFrame(df_input, index=pd.Index(name=self.id.name, data=id_index, dtype=np.int64))
        ret.name = self.name
        return ret

    def __contains__(self, val):
        """
        Check if the given value (i.e., column) exists in this table
        """
        return val in self.__colids or val in self.__indices

    def get_foreign_columns(self):
        """
        Determine the names of all columns that link to another DynamicTable, i.e.,
        find all DynamicTableRegion type columns. Similar to a foreign key in a
        database, a DynamicTableRegion column references elements in another table.

        :returns: List of strings with the column names
        """
        col_names = []
        for col_index, col in enumerate(self.columns):
            if isinstance(col, DynamicTableRegion):
                col_names.append(col.name)
        return col_names

    def has_foreign_columns(self):
        """
        Does the table contain DynamicTableRegion columns

        :returns: True if the table contains a DynamicTableRegion column, else False
        """
        for col_index, col in enumerate(self.columns):
            if isinstance(col, DynamicTableRegion):
                return True
        return False

    @docval({'name': 'other_tables', 'type': (list, tuple, set),
             'doc': "List of additional tables to consider in the search. Usually this "
                    "parameter is used for internal purposes, e.g., when we need to "
                    "consider AlignedDynamicTable", 'default': None},
            allow_extra=False)
    def get_linked_tables(self, **kwargs):
        """
        Get a list of the full list of all tables that are being linked to directly or indirectly
        from this table via foreign DynamicTableColumns included in this table or in any table that
        can be reached through DynamicTableRegion columns

        Returns: List of NamedTuple objects with:
                * 'source_table' : The source table containing the DynamicTableRegion column
                * 'source_column' : The relevant DynamicTableRegion column in the 'source_table'
                * 'target_table' : The target DynamicTable; same as source_column.table.
        """
        link_type = NamedTuple('DynamicTableLink',
                               [('source_table', DynamicTable),
                                ('source_column', DynamicTableRegion | VectorIndex),
                                ('target_table', DynamicTable)])
        curr_tables = [self, ]  # Set of tables
        other_tables = getargs('other_tables', kwargs)
        if other_tables is not None:
            curr_tables += other_tables
        curr_index = 0
        foreign_cols = []
        while curr_index < len(curr_tables):
            for col_index, col in enumerate(curr_tables[curr_index].columns):
                if isinstance(col, DynamicTableRegion):
                    foreign_cols.append(link_type(source_table=curr_tables[curr_index],
                                                  source_column=col,
                                                  target_table=col.table))
                    curr_table_visited = False
                    for t in curr_tables:
                        if t is col.table:
                            curr_table_visited = True
                    if not curr_table_visited:
                        curr_tables.append(col.table)
            curr_index += 1
        return foreign_cols

    @docval({'name': 'exclude', 'type': set, 'doc': 'Set of column names to exclude from the dataframe',
             'default': None},
            {'name': 'index', 'type': bool,
             'doc': ('Whether to return indices for a DynamicTableRegion column. If False, nested dataframes will be '
                     'returned.'),
             'default': False}
            )
    def to_dataframe(self, **kwargs):
        """
        Produce a pandas DataFrame containing this table's data.

        If this table contains a DynamicTableRegion, by default,

        If exclude is None, this is equivalent to table.get(slice(None, None, None), index=False).
        """
        arg = slice(None, None, None)  # select all rows
        sel = self.__get_selection_as_dict(arg, df=True, **kwargs)
        ret = self.__get_selection_as_df(sel)
        return ret

    def _repr_html_(self) -> str:
        """Generates the HTML representation of the object."""
        header_text = self.name if self.name == self.__class__.__name__ else f"{self.name} ({self.__class__.__name__})"
        html_repr = self.css_style + self.js_script
        html_repr += "<div class='container-wrap'>"
        html_repr += f"<div class='container-header'><div class='xr-obj-type'><h3>{header_text}</h3></div></div>"
        html_repr += self._closed_file_warning_html()
        html_repr += self.generate_html_repr()
        html_repr += "</div>"
        return html_repr

    def generate_html_repr(self, level: int = 0, access_code: str = "", nrows: int = 4):
        out = ""
        for key, value in self.fields.items():
            if key not in ("id", "colnames", "columns"):
                out += self._generate_field_html(key, value, level, access_code)

        # Generate columns section (field-style, individually collapsed by default)
        col_desc_inner = ""
        inner_level = level + 1
        for name in self.colnames:
            col = self[name]
            # For ragged arrays (VectorIndex), get description from the final target VectorData
            if isinstance(col, VectorIndex):
                desc = col.get_target_data().description
            else:
                desc = col.description
            col_access_code = f"{access_code}['{name}']" if access_code else f"['{name}']"
            col_desc_inner += (
                f'<details><summary style="display: list-item; margin-left: {inner_level * 20}px;" '
                f'class="container-fields field-key" title="{col_access_code}"><b>{name}</b></summary>'
                f'<div style="margin-left: {(inner_level + 1) * 20}px;" class="container-fields">'
                f'<span class="field-value">{desc}</span></div></details>'
            )

        out += (
            f'<details><summary style="display: list-item; margin-left: {level * 20}px;" '
            f'class="container-fields field-key"><b>columns</b></summary>{col_desc_inner}</details>'
        )

        try:
            inside = f"{self[:min(nrows, len(self))].to_html()}"

            if len(self) >= nrows + 1:
                inside += f"<p>... and {len(self) - nrows} more row(s).</p>"
        except Exception as e:
            reason = "the file backing this object is closed" if self._file_is_closed() else str(e)
            inside = f"<p><em>{type(self).__name__} (unable to render table data: {reason})</em></p>"

        out += (
            f'<details><summary style="display: list-item; margin-left: {level * 20}px;" '
            f'class="container-fields field-key" title="{access_code}"><b>table</b></summary>{inside}</details>'
        )
        return out

    @classmethod
    @docval(
        {'name': 'df', 'type': pd.DataFrame, 'doc': 'source DataFrame'},
        {'name': 'name', 'type': str, 'doc': 'the name of this table'},
        {
            'name': 'index_column',
            'type': str,
            'doc': 'if provided, this column will become the table\'s index',
            'default': None
        },
        {
            'name': 'table_description',
            'type': str,
            'doc': 'a description of what is in the resulting table',
            'default': ''
        },
        {
            'name': 'columns',
            'type': (list, tuple),
            'doc': 'a list/tuple of dictionaries specifying columns in the table',
            'default': None
        },
        allow_extra=True
    )
    def from_dataframe(cls, **kwargs):
        '''
        Construct an instance of DynamicTable (or a subclass) from a pandas DataFrame.

        The columns of the resulting table are defined by the columns of the
        dataframe and the index by the dataframe's index (make sure it has a
        name!) or by a column whose name is supplied to the index_column
        parameter. We recommend that you supply *columns* - a list/tuple of
        dictionaries containing the name and description of the column- to help
        others understand the contents of your table. See
        :py:class:`~hdmf.common.table.DynamicTable` for more details on *columns*.
        '''

        columns = kwargs.pop('columns')
        df = kwargs.pop('df')
        name = kwargs.pop('name')
        index_column = kwargs.pop('index_column')
        table_description = kwargs.pop('table_description')
        column_descriptions = kwargs.pop('column_descriptions', dict())

        supplied_columns = dict()
        if columns:
            supplied_columns = {x['name']: x for x in columns}

        class_cols = {x['name']: x for x in cls.__columns__}
        required_cols = set(x['name'] for x in cls.__columns__ if 'required' in x and x['required'])
        df_cols = df.columns
        if required_cols - set(df_cols):
            raise ValueError('missing required cols: ' + str(required_cols - set(df_cols)))
        if set(supplied_columns.keys()) - set(df_cols):
            raise ValueError('cols specified but not provided: ' + str(set(supplied_columns.keys()) - set(df_cols)))
        columns = []
        for col_name in df_cols:
            if col_name in class_cols:
                columns.append(class_cols[col_name])
            elif col_name in supplied_columns:
                columns.append(supplied_columns[col_name])
            else:
                columns.append({'name': col_name,
                                'description': column_descriptions.get(col_name, 'no description')})
                if _is_collection(df[col_name].iloc[0]):
                    lengths = [_get_length(x) for x in df[col_name]]
                    if not lengths[1:] == lengths[:-1]:
                        columns[-1].update(index=True)

        if index_column is not None:
            ids = ElementIdentifiers(name=index_column, data=df[index_column].values.tolist())
        else:
            index_name = df.index.name if df.index.name is not None else 'id'
            ids = ElementIdentifiers(name=index_name, data=df.index.values.tolist())

        columns = cls.__build_columns(columns, df=df)

        return cls(name=name, id=ids, columns=columns, description=table_description, **kwargs)

    def copy(self):
        """
        Return a copy of this DynamicTable.
        This is useful for linking.
        """
        kwargs = dict(name=self.name, id=self.id, columns=self.columns, description=self.description,
                      colnames=self.colnames)
        return self.__class__(**kwargs)


@register_class('DynamicTableRegion')
class DynamicTableRegion(VectorData):
    """
    DynamicTableRegion provides a link from one table to an index or region of another. The `table`
    attribute is another `DynamicTable`, indicating which table is referenced. The data is int(s)
    indicating the row(s) (0-indexed) of the target array. `DynamicTableRegion`s can be used to
    associate multiple rows with the same meta-data without data duplication. They can also be used to
    create hierarchical relationships between multiple `DynamicTable`s. `DynamicTableRegion` objects
    may be paired with a `VectorIndex` object to create ragged references, so a single cell of a
    `DynamicTable` can reference many rows of another `DynamicTable`.
    """

    __fields__ = (
        'table',
    )

    @docval({'name': 'name', 'type': str, 'doc': 'the name of this VectorData'},
            {'name': 'data', 'type': ('array_data', 'data'),
             'doc': 'a dataset where the first dimension is a concatenation of multiple vectors'},
            {'name': 'description', 'type': str, 'doc': 'a description of what this region represents'},
            {'name': 'table', 'type': DynamicTable,
             'doc': 'the DynamicTable this region applies to', 'default': None},
            {'name': 'validate_data', 'type': bool,
             'doc': 'whether to validate the data is in bounds of the linked table', 'default': True},
            allow_positional=AllowPositional.WARNING)
    def __init__(self, **kwargs):
        table, validate_data = popargs('table', 'validate_data', kwargs)
        data = getargs('data', kwargs)
        self._validate_data = validate_data
        if self._validate_data:
            self._validate_index_in_range(data, table)

        super().__init__(**kwargs)
        if table is not None:  # set the table attribute using fields to avoid another validation in the setter
            self.fields['table'] = table

    def _check_indices_in_bounds(self, data, table):
        """Check if data contains indices that are out of bounds.

        Args:
            data: Single index or array of indices to check
            table: The DynamicTable to check bounds against

        Returns:
            Error message string if validation fails, None if validation passes or table is None
        """
        if not table:
            return None

        # Convert to numpy array for efficient checking
        if isinstance(data, (list, tuple)):
            data_arr = np.array(data)
        elif np.isscalar(data):
            data_arr = np.array([data])
        else:
            data_arr = data[:]

        # Find indices that are out of bounds
        violators = np.where((data_arr >= len(table)) | (data_arr < 0))[0]
        if violators.size > 0:
            return (
                f"DynamicTableRegion values {data_arr[violators]} are out of bounds for "
                f"{type(table)} '{table.name}'."
            )
        return None

    def _validate_index_in_range(self, data, table):
        """If data contains an index that is out of bounds, then raise an error.
        If the object is being constructed from a file, raise a warning instead to ensure invalid data can still be
        read.
        """
        error_msg = self._check_indices_in_bounds(data, table)
        if error_msg:
            self._error_on_new_warn_on_construct(error_msg, error_cls=IndexError)

    @property
    def table(self):
        """The DynamicTable this DynamicTableRegion is pointing to"""
        return self.fields.get('table')

    @table.setter
    def table(self, table):
        """
        Set the table this DynamicTableRegion should be pointing to.

        This will validate all data elements in this DynamicTableRegion to ensure they are within bounds if
        validate_data was set to True.

        :param table: The DynamicTable this DynamicTableRegion should be pointing to

        :raises: AttributeError if table is already in fields
        :raises: IndexError if the current indices are out of bounds for the new table given by val
        """
        if table is None:
            return
        if 'table' in self.fields:
            msg = "can't set attribute 'table' -- already set"
            raise AttributeError(msg)

        self.fields['table'] = table
        if self._validate_data:
            self._validate_index_in_range(self.data, table)

    @property
    def validate_data(self):
        """Whether to validate that data is in bounds of the linked table"""
        return self._validate_data

    @validate_data.setter
    @docval({'name': 'val', 'type': bool, 'doc': 'whether to validate data is in bounds of the linked table'})
    def validate_data(self, **kwargs):
        """Set whether to validate data is in bounds of the linked table."""
        val = getargs('val', kwargs)
        self._validate_data = val

    def extend(self, arg):
        """Add all elements of the iterable arg to the end of this DynamicTableRegion.

        This override uses efficient batch validation instead of validating element-by-element.
        """
        # Use the parent Data class extend which calls _validate_new_data for batch validation
        # Skip VectorData.extend which would fall back to element-by-element add_row
        from hdmf.container import Data
        Data.extend(self, arg)

    def __getitem__(self, arg):
        return self.get(arg)

    def get(self, arg, index=False, df=True, **kwargs):
        """
        Subset the DynamicTableRegion

        :param arg: Key defining which elements of the table to select. This may be one of the following:

            1) string with the name of the column to select
            2) a tuple consisting of (int, str) where the int selects the row and the string identifies the
               column to select by name
            3) int, list of ints, array, or slice selecting a set of full rows in the table. If an int is used, then
               scalars are returned for each column that has a single value. If a list, array, or slice is used and
               df=False, then lists are returned for each column, even if the list, array, or slice resolves to a
               single row.

        :param index: Boolean indicating whether to return indices of the DTR (default False)
        :param df: Boolean indicating whether to return the result as a pandas DataFrame (default True)

        :return: Result from self.table[...] with the appropriate selection based on the
                 rows selected by this DynamicTableRegion
        """
        if not df and not index:
            # returning nested lists of lists for DTRs and ragged DTRs is complicated and not yet supported
            raise ValueError('DynamicTableRegion.get() with df=False and index=False is not yet supported.')
        # treat the list of indices as data that can be indexed. then pass the
        # result to the table to get the data
        if isinstance(arg, tuple):
            arg1 = arg[0]
            arg2 = arg[1]
            return self.table[self.data[arg1], arg2]
        elif isinstance(arg, str):
            return self.table[arg]
        elif np.issubdtype(type(arg), np.integer):
            if arg >= _get_length(self.data):
                raise IndexError('index {} out of bounds for data of length {}'.format(arg, _get_length(self.data)))
            ret = self.data[arg]
            if not index:
                ret = self.table.get(ret, df=df, index=index, **kwargs)
            return ret
        elif isinstance(arg, (list, slice, np.ndarray)):
            idx = arg
            # get the data at the specified indices
            if isinstance(self.data, (tuple, list)) and isinstance(idx, (list, np.ndarray)):
                ret = [self.data[i] for i in idx]
            else:
                ret = self.data[idx]

            # dereference them if necessary
            if not index:
                # These lines are needed because indexing Dataset with a list/ndarray
                # of ints requires the list to be sorted.
                #
                # First get the unique elements, retrieve them from the table, and then
                # reorder the result according to the original index that the user passed in.
                #
                # When not returning a DataFrame, we need to recursively sort the subelements
                # of the list we are returning. This is carried out by the recursive method _index_lol
                #
                # Region data are row indices, so the unique elements are cast to an integer dtype.
                # This matters when `ret` is empty (a region row that references no target rows):
                # np.unique of an empty list is float64, which is not a valid index into a column
                # whose data is a numpy array.
                uniq = np.unique(ret).astype(np.int64, copy=False)
                lut = {val: i for i, val in enumerate(uniq)}
                values = self.table.get(uniq, df=df, index=index, **kwargs)
                if df:
                    ret = values.iloc[[lut[i] for i in ret]]
                else:
                    ret = self._index_lol(values, ret, lut)
            return ret
        else:
            raise ValueError("unrecognized argument: '%s'" % arg)

    def _index_lol(self, result, index, lut):
        """
        This is a helper function for indexing a list of lists/ndarrays. When not returning a
        DataFrame, indexing a DynamicTable will return a list of lists and ndarrays. To sort
        the result of a DynamicTable index according to the order of the indices passed in by the
        user, we have to recursively sort the sub-lists/sub-ndarrays.
        """
        ret = list()
        for col in result:
            if isinstance(col, list):
                if isinstance(col[0], list):
                    # list of columns that need to be sorted
                    ret.append(self._index_lol(col, index, lut))
                else:
                    # list of elements, one for each row to return
                    ret.append([col[lut[i]] for i in index])
            elif isinstance(col, np.ndarray):
                ret.append(np.array([col[lut[i]] for i in index], dtype=col.dtype))
            else:
                raise ValueError('unrecognized column type: %s. Expected list or np.ndarray' % type(col))
        return ret

    def to_dataframe(self, **kwargs):
        """
        Convert the whole DynamicTableRegion to a pandas dataframe.

        Keyword arguments are passed through to the to_dataframe method of DynamicTable that
        is being referenced (i.e., self.table). This allows specification of the 'exclude'
        parameter and any other parameters of DynamicTable.to_dataframe.
        """
        return self.table.to_dataframe(**kwargs).iloc[self.data[:]]

    @property
    def shape(self):
        """
        Define the shape, i.e., (num_rows, num_columns) of the selected table region
        :return: Shape tuple with two integers indicating the number of rows and number of columns
        """
        return (_get_length(self.data), len(self.table.columns))

    def __repr__(self):
        """
        :return: Human-readable string representation of the DynamicTableRegion
        """
        cls = self.__class__
        template = "%s %s.%s at 0x%d\n" % (self.name, cls.__module__, cls.__name__, id(self))
        template += "    Target table: %s %s.%s at 0x%d\n" % (self.table.name,
                                                              self.table.__class__.__module__,
                                                              self.table.__class__.__name__,
                                                              id(self.table))
        return template

    def _validate_on_set_parent(self):
        # when this DynamicTableRegion is added to a parent, check:
        # 1) if the table was read from a written file, no need to validate further
        p = self.table
        while p is not None:
            if p.container_source is not None:
                return super()._validate_on_set_parent()
            p = p.parent

        # 2) if none of the ancestors are ancestors of the linked-to table, then when this is written, the table
        # field will point to a table that is not in the file
        table_ancestor_ids = [id(x) for x in self.table.get_ancestors()]
        self_ancestor_ids = [id(x) for x in self.get_ancestors()]

        if set(table_ancestor_ids).isdisjoint(self_ancestor_ids):
            msg = (f"The linked table for DynamicTableRegion '{self.name}' does not share an ancestor with the "
                   "DynamicTableRegion.")
            warn(msg, stacklevel=2)
        return super()._validate_on_set_parent()

    def _validate_new_data(self, data):
        """Validate a batch of indices before adding to this DynamicTableRegion.

        Validation only occurs if validate_data was set to True (the default).
        """
        if self._validate_data:
            error_msg = self._check_indices_in_bounds(data, self.table)
            if error_msg:
                raise IndexError(error_msg)

    def _validate_new_data_element(self, arg):
        """Validate that the new index is within bounds of the table. Raises an IndexError if not.

        Validation only occurs if validate_data was set to True (the default).
        """
        if self._validate_data:
            error_msg = self._check_indices_in_bounds(arg, self.table)
            if error_msg:
                raise IndexError(error_msg)


def _uint_precision(elements):
    """ Calculate the uint precision needed to encode a set of elements """
    n_elements = elements
    if _is_collection(elements):
        n_elements = _get_length(elements)
    return np.dtype('uint%d' % (8 * max(1, int((2 ** np.ceil((np.ceil(np.log2(n_elements)) - 8) / 8)))))).type


def _map_elements(uint, elements):
    """ Map CV terms to their uint index """
    return {element: uint(index) for index, element in enumerate(elements[:])}


@register_class('EnumData', EXP_NAMESPACE)
class EnumData(VectorData):
    """
    A n-dimensional dataset that can contain elements from fixed set of elements.
    """

    __fields__ = ('elements', )

    @docval({'name': 'name', 'type': str, 'doc': 'the name of this column'},
            {'name': 'description', 'type': str, 'doc': 'a description for this column'},
            {'name': 'data', 'type': ('array_data', 'data'),
             'doc': 'integers that index into elements for the value of each row', 'default': list()},
            {'name': 'elements', 'type': ('array_data', 'data', VectorData), 'default': list(),
             'doc': 'lookup values for each integer in ``data``'},
            allow_positional=AllowPositional.WARNING)
    def __init__(self, **kwargs):
        elements = popargs('elements', kwargs)
        super().__init__(**kwargs)
        if not isinstance(elements, VectorData):
            elements = VectorData(name='%s_elements' % self.name, data=elements,
                                  description='fixed set of elements referenced by %s' % self.name)
        self.elements = elements
        if len(self.elements) > 0:
            self.__uint = _uint_precision(self.elements.data)
            self.__revidx = _map_elements(self.__uint, self.elements.data)
        else:
            self.__revidx = dict()  # a map from term to index
            self.__uint = None  # the precision needed to encode all terms

    def __add_term(self, term):
        """
        Add a new CV term, and return it's corresponding index

        Returns:
            The index of the term
        """
        if term not in self.__revidx:
            # get minimum uint precision needed for elements
            self.elements.append(term)
            uint = _uint_precision(self.elements)
            if self.__uint is uint:
                # add the new term to the index-term map
                self.__revidx[term] = self.__uint(len(self.elements) - 1)
            else:
                # remap terms to their uint and bump the precision of existing data
                self.__uint = uint
                self.__revidx = _map_elements(self.__uint, self.elements)
                for i in range(_get_length(self.data)):
                    self.data[i] = self.__uint(self.data[i])
        return self.__revidx[term]

    def __getitem__(self, arg):
        return self.get(arg, index=False)

    def _get_helper(self, idx, index=False, join=False, **kwargs):
        """
        A helper function for getting elements elements

        This helper function contains the post-processing of retrieve indices. By separating this,
        it allows customizing processing of indices before resolving the elements elements
        """
        if index:
            return idx
        if not np.isscalar(idx):
            idx = np.asarray(idx)
            # Load the full set of elements and index it in memory. An h5py-backed elements dataset
            # requires its selection indices to be sorted and free of duplicates, while enum indices
            # are arbitrarily ordered and repeat; indexing an in-memory array has no such constraint.
            # The elements are a small fixed set, so reading them all is cheap. Selecting a small
            # number of rows from an elements dataset with very high cardinality reads more than
            # strictly needed, which is not the case EnumData is designed for.
            elements = np.asarray(self.elements.get(np.s_[:], **kwargs))
            ret = elements[idx]
            if join:
                ret = ''.join(ret.ravel())
        else:
            ret = self.elements.get(idx, **kwargs)
        return ret

    def get(self, arg, index=False, join=False, **kwargs):
        """
        Return elements elements for the given argument.

        Args:
            index (bool):      Return indices, do not return CV elements
            join (bool):       Concatenate elements together into a single string

        Returns:
            CV elements if *join* is False or a concatenation of all selected
            elements if *join* is True.
        """
        idx = self.data[arg]
        return self._get_helper(idx, index=index, join=join, **kwargs)

    @docval({'name': 'val', 'type': None, 'doc': 'the value to add to this column'},
            {'name': 'index', 'type': bool, 'doc': 'whether or not the value being added is an index',
             'default': False})
    def add_row(self, **kwargs):
        """Append a data value to this EnumData column

        If an element is provided for *val* (i.e. *index* is False), the correct
        index value will be determined. Otherwise, *val* will be added as provided.
        """
        val, index = getargs('val', 'index', kwargs)
        if not index:
            val = self.__add_term(val)
        super().append(val)


@register_class('MeaningsTable')
class MeaningsTable(DynamicTable):
    """
    A table to store information about the meanings of values in a referenced VectorData object.

    All possible values of the referenced VectorData object should be present in the 'value' column
    of this table, even if the value is not observed in the data. Additional columns may be
    added to store additional metadata about each value.

    The name of the MeaningsTable is automatically set to "{target.name}_meanings" based on
    the referenced VectorData object. For example, if the referenced VectorData object is named
    "stimulus_type", the MeaningsTable will be named "stimulus_type_meanings".
    """

    __fields__ = (
        {'name': 'target', 'child': False},
    )

    __columns__ = (
        {'name': 'value', 'description': 'The value in the referenced VectorData object.', 'required': True},
        {'name': 'meaning', 'description': 'The meaning of the value.', 'required': True},
    )

    @docval({'name': 'target', 'type': VectorData,
             'doc': 'the VectorData object for which this table provides meanings'},
            {'name': 'description', 'type': str,
             'doc': 'a description of what is in this table', 'default': None},
            {'name': 'id', 'type': ('array_data', 'data', ElementIdentifiers),
             'doc': 'the identifiers for this table', 'default': None},
            {'name': 'columns', 'type': (tuple, list), 'doc': 'the columns in this table', 'default': None},
            {'name': 'colnames', 'type': 'array_data',
             'doc': 'the ordered names of the columns in this table. columns must also be provided.',
             'default': None},
            allow_positional=AllowPositional.WARNING)
    def __init__(self, **kwargs):
        target = popargs('target', kwargs)
        kwargs['name'] = f"{target.name}_meanings"
        description = kwargs.get('description')
        if description is None:
            kwargs['description'] = f"Meanings for values in '{target.name}'"
        super().__init__(**kwargs)
        self.target = target
        values = self['value'].data[:]
        if len(set(values)) != len(values):
            self._error_on_new_warn_on_construct(
                f"MeaningsTable '{self.name}' has more than one row for the same value. "
                "Each value can have only one meaning."
            )

    @docval({'name': 'value', 'type': None, 'doc': 'the value in the referenced VectorData object'},
            {'name': 'meaning', 'type': str, 'doc': 'the meaning of the value'},
            {'name': 'id', 'type': int, 'doc': 'the ID for the row', 'default': None},
            {'name': 'enforce_unique_id', 'type': bool, 'doc': 'enforce that the id in the table must be unique',
             'default': False},
            allow_extra=True)
    def add_row(self, **kwargs):
        """Add a row to the table mapping a value to its meaning."""
        value = getargs('value', kwargs)
        if value in self['value'].data:
            raise ValueError(
                f"MeaningsTable '{self.name}' already has a row for value {value!r}. "
                "Each value can have only one meaning."
            )
        super().add_row(**kwargs)
