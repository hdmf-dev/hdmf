import pandas as pd
import unittest
import warnings
from hdmf.common import DynamicTable, VectorData, get_type_map, get_manager
from hdmf.common import CORE_NAMESPACE as HDMF_COMMON_NAMESPACE
from hdmf import TermSet, TermSetWrapper
from hdmf.backends.hdf5 import HDF5IO
from hdmf.common.resources import HERD, Key
from hdmf import Data, Container, HERDManager
from hdmf.testing import TestCase, remove_test_file
import numpy as np
from tests.unit.build_tests.test_io_map import Bar
from tests.unit.helpers.utils import create_test_type_map, CORE_NAMESPACE
from hdmf.spec import GroupSpec, AttributeSpec, DatasetSpec
from glob import glob
from pathlib import Path
from tempfile import TemporaryDirectory
import zipfile

try:
    import linkml_runtime  # noqa: F401
    LINKML_INSTALLED = True
except ImportError:
    LINKML_INSTALLED = False


class HERDManagerContainer(Container, HERDManager):

    __fields__ = (
        {'name': 'external_resources', 'child': True, 'required_name': 'external_resources'},
    )

    def __init__(self, **kwargs):
        kwargs['name'] = 'HERDManagerContainer'
        super().__init__(**kwargs)


class TestHERD(TestCase):

    def setUpContainer(self):
        er = HERD()
        file = HERDManagerContainer(name='file')
        file2 = HERDManagerContainer(name='file2')
        er.add_ref(container=file,
                   key='special',
                   entity_id="id11",
                   entity_uri='url11')
        er.add_ref(container=file2,
                   key='key2',
                   entity_id="id12",
                   entity_uri='url12')

        return er

    def remove_er_files(self):
        remove_test_file('./entities.tsv')
        remove_test_file('./entity_keys.tsv')
        remove_test_file('./objects.tsv')
        remove_test_file('./object_keys.tsv')
        remove_test_file('./keys.tsv')
        remove_test_file('./files.tsv')
        remove_test_file('./HERD.zip')
        remove_test_file('./HERD2.zip')

    def child_tsv(self, external_resources):
        for child in external_resources.children:
            df = child.to_dataframe()
            df.to_csv('./'+child.name+'.tsv', sep='\t', index=False)

    def zip_child(self, zip_file):
        files = glob('*.tsv')
        with zipfile.ZipFile(zip_file, 'w') as zipF:
          for file in files:
              zipF.write(file)

    def test_to_dataframe(self):
        # Setup complex external resources with keys reused across objects and
        # multiple resources per key
        er = HERD()
        # Add a species dataset with 2 keys
        data1 = Data(
            name='data_name',
            data=np.array(
                [('Mus musculus', 9, 81.0), ('Homo sapiens', 3, 27.0)],
                dtype=[('species', 'U14'), ('age', 'i4'), ('weight', 'f4')]
            )
        )

        data2 = Data(
            name='data_name',
            data=np.array(
                [('Mus musculus', 9, 81.0), ('Homo sapiens', 3, 27.0)],
                dtype=[('species', 'U14'), ('age', 'i4'), ('weight', 'f4')]
            )
        )

        file_1 = HERDManagerContainer(name='file_1')
        file_2 = HERDManagerContainer(name='file_2')

        data1.parent = file_1
        data2.parent = file_2
        er.add_ref(container=data1,
                   field='species',
                   key='Mus musculus',
                   entity_id='NCBI:txid10090',
                   entity_uri='https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?id=10090')
        er.add_ref(container=data2,
                   field='species',
                   key='Homo sapiens',
                   entity_id='NCBI:txid9606',
                   entity_uri='https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?id=9606')

        # Convert to dataframe and compare against the expected result
        result_df = er.to_dataframe()
        expected_df_data = \
            {'file_object_id': {0: file_1.object_id, 1: file_2.object_id},
             'objects_idx': {0: 0, 1: 1},
             'object_id': {0: data1.object_id, 1: data2.object_id},
             'files_idx': {0: 0, 1: 1},
             'object_type': {0: 'Data', 1: 'Data'},
             'relative_path': {0: '', 1: ''},
             'field': {0: 'species', 1: 'species'},
             'keys_idx': {0: 0, 1: 1},
             'key': {0: 'Mus musculus', 1: 'Homo sapiens'},
             'entities_idx': {0: 0, 1: 1},
             'entity_id': {0: 'NCBI:txid10090', 1: 'NCBI:txid9606'},
             'entity_uri': {0: 'https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?id=10090',
                            1: 'https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?id=9606'}}
        expected_df = pd.DataFrame.from_dict(expected_df_data)
        expected_df = expected_df.astype({'keys_idx': 'uint32',
                                          'objects_idx': 'uint32',
                                          'files_idx': 'uint32',
                                          'entities_idx': 'uint32'})
        pd.testing.assert_frame_equal(result_df, expected_df)

    def populated_herd(self):
        """Return a HERD holding a single reference."""
        er = HERD()
        file = HERDManagerContainer(name='file')
        container = Container(name='Container')
        container.parent = file
        er.add_ref(container=container,
                   key='Mus musculus',
                   entity_id='NCBI:txid10090',
                   entity_uri='https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?id=10090')
        return er

    def test_to_dataframe_empty(self):
        # An empty HERD yields an empty frame whose columns match those of a populated one
        populated_df = self.populated_herd().to_dataframe()
        result_df = HERD().to_dataframe()
        self.assertEqual(len(result_df), 0)
        self.assertListEqual(list(result_df.columns), list(populated_df.columns))
        for col in ('keys_idx', 'objects_idx', 'files_idx', 'entities_idx'):
            self.assertEqual(result_df[col].dtype, populated_df[col].dtype)

    def test_to_dataframe_empty_use_categories(self):
        populated_df = self.populated_herd().to_dataframe(use_categories=True)
        result_df = HERD().to_dataframe(use_categories=True)
        self.assertEqual(len(result_df), 0)
        self.assertListEqual(list(result_df.columns), list(populated_df.columns))

    def test_repr_empty(self):
        er = HERD()
        # repr and HTML repr must not raise on an empty HERD
        self.assertIn('0 key(s)', repr(er))
        html = er._repr_html_()
        self.assertIn('No external resource references', html)

    def test_repr_populated(self):
        er = HERD()
        file = HERDManagerContainer(name='file')
        container = Container(name='Container')
        container.parent = file
        er.add_ref(container=container,
                   key='Mus musculus',
                   entity_id='NCBITaxon:10090',
                   entity_uri='http://x')
        text = repr(er)
        self.assertIn('1 key(s), 1 entity(ies), 1 object(s), 1 file(s)', text)
        # the HTML repr surfaces the flattened table content
        html = er._repr_html_()
        self.assertIn('NCBITaxon:10090', html)
        self.assertIn('http://x', html)

    def test_assert_external_resources_equal(self):
        file = HERDManagerContainer(name='file')
        ref_container_1 = Container(name='Container_1')
        ref_container_1.parent = file
        er_left = HERD()
        er_left.add_ref(container=ref_container_1,
                        key='key1',
                        entity_id="id11",
                        entity_uri='url11')

        er_right = HERD()
        er_right.add_ref(container=ref_container_1,
                         key='key1',
                         entity_id="id11",
                         entity_uri='url11')

        self.assertTrue(HERD.assert_external_resources_equal(er_left,
                                                                          er_right))

    def test_invalid_keys_assert_external_resources_equal(self):
        # use the same file and container so that only the keys table differs
        file = HERDManagerContainer(name='file')
        container = Container(name='Container')
        container.parent = file

        er_left = HERD()
        er_left.add_ref(container=container,
                        key='key1',
                        entity_id="id11",
                        entity_uri='url11')

        er_right = HERD()
        er_right.add_ref(container=container,
                         key='invalid',
                         entity_id="id11",
                         entity_uri='url11')

        with self.assertRaises(AssertionError):
            HERD.assert_external_resources_equal(er_left,
                                                              er_right)

    def test_invalid_objects_assert_external_resources_equal(self):
        # use the same file but different containers so that only the objects table differs
        file = HERDManagerContainer(name='file')
        container1 = Container(name='Container1')
        container2 = Container(name='Container2')
        container1.parent = file
        container2.parent = file

        er_left = HERD()
        er_left.add_ref(container=container1,
                        key='key1',
                        entity_id="id11",
                        entity_uri='url11')

        er_right = HERD()
        er_right.add_ref(container=container2,
                         key='key1',
                         entity_id="id11",
                         entity_uri='url11')

        with self.assertRaises(AssertionError):
            HERD.assert_external_resources_equal(er_left,
                                                              er_right)

    def test_invalid_entity_assert_external_resources_equal(self):
        # use the same file and container so that only the entities table differs
        file = HERDManagerContainer(name='file')
        container = Container(name='Container')
        container.parent = file

        er_left = HERD()
        er_left.add_ref(container=container,
                        key='key1',
                        entity_id="invalid",
                        entity_uri='invalid')

        er_right = HERD()
        er_right.add_ref(container=container,
                         key='key1',
                         entity_id="id11",
                         entity_uri='url11')

        with self.assertRaises(AssertionError):
            HERD.assert_external_resources_equal(er_left,
                                                              er_right)

    def test_invalid_object_keys_assert_external_resources_equal(self):
        # use the same file and container so that only the object_keys table differs
        file = HERDManagerContainer(name='file')
        container = Container(name='Container')
        container.parent = file

        er_left = HERD()
        er_left.add_ref(container=container,
                        key='key1',
                        entity_id="id11",
                        entity_uri='url11')

        er_right = HERD()
        er_right.add_ref(container=container,
                         key='key1',
                         entity_id="id11",
                         entity_uri='url11')
        # add a spurious object-key relationship so that only the object_keys table differs
        er_right._add_object_key(er_right.objects.row[0], er_right.keys.row[0])

        with self.assertRaises(AssertionError):
            HERD.assert_external_resources_equal(er_left,
                                                              er_right)

    def test_invalid_entity_keys_assert_external_resources_equal(self):
        # use the same file and container so that every table except entity_keys is identical
        file = HERDManagerContainer(name='file')
        container = Container(name='Container')
        container.parent = file

        er_left = HERD()
        er_left.add_ref(container=container,
                        key='key1',
                        entity_id="id11",
                        entity_uri='url11')

        er_right = HERD()
        er_right.add_ref(container=container,
                         key='key1',
                         entity_id="id11",
                         entity_uri='url11')
        # add a spurious entity-key relationship so that only the entity_keys table differs
        er_right._add_entity_key(er_right.entities.row[0], er_right.keys.row[0])

        with self.assertRaises(AssertionError):
            HERD.assert_external_resources_equal(er_left,
                                                              er_right)

    def test_add_ref_search_for_file(self):
        em = HERDManagerContainer()
        er = HERD()
        er.add_ref(container=em, key='key1',
                   entity_id='entity_id1', entity_uri='entity1')
        self.assertEqual(er.keys.data, [('key1',)])
        self.assertEqual(er.entities.data, [('entity_id1', 'entity1')])
        self.assertEqual(er.objects.data, [(0, em.object_id, 'HERDManagerContainer', '', '')])

    def test_add_ref_search_for_file_parent(self):
        em = HERDManagerContainer()

        child = Container(name='child')
        child.parent = em

        er = HERD()
        er.add_ref(container=child, key='key1',
                   entity_id='entity_id1', entity_uri='entity1')
        self.assertEqual(er.keys.data, [('key1',)])
        self.assertEqual(er.entities.data, [('entity_id1', 'entity1')])
        self.assertEqual(er.objects.data, [(0, child.object_id, 'Container', '', '')])

    def test_add_ref_search_for_file_nested_parent(self):
        em = HERDManagerContainer()

        nested_child = Container(name='nested_child')
        child = Container(name='child')
        nested_child.parent = child
        child.parent = em

        er = HERD()
        er.add_ref(container=nested_child, key='key1',
                   entity_id='entity_id1', entity_uri='entity1')
        self.assertEqual(er.keys.data, [('key1',)])
        self.assertEqual(er.entities.data, [('entity_id1', 'entity1')])
        self.assertEqual(er.objects.data, [(0, nested_child.object_id, 'Container', '', '')])

    def test_add_ref_search_for_file_error(self):
        container = Container(name='container')
        er = HERD()

        with self.assertRaises(ValueError):
            er.add_ref(container=container,
                       key='key1',
                       entity_id='entity_id1',
                       entity_uri='entity1')

    # TODO: Add this once you've created a HDMF_file to rework testing
    # def test_add_ref_file_mismatch(self):
    #     file = HERDManagerContainer(name='file')
    #     file2 = HERDManagerContainer()
    #
    #     nested_child = Container(name='nested_child')
    #     child = Container(name='child')
    #     nested_child.parent = child
    #     child.parent = file
    #
    #     er = HERD()
    #     with self.assertRaises(ValueError):
    #         er.add_ref(file=file2, container=nested_child, key='key1',
    #                    entity_id='entity_id1', entity_uri='entity1')

    @unittest.skipIf(not LINKML_INSTALLED, "optional LinkML module is not installed")
    def test_check_termset_wrapper(self):
        terms = TermSet(term_schema_path='tests/unit/example_test_term_set.yaml')

        # create children and add parent
        col1 = VectorData(
            name='Species_1',
            description='...',
            data=TermSetWrapper(value=['Homo sapiens'], termset=terms)
        )
        species = DynamicTable(name='species', description='My species', columns=[col1])
        objs = species.all_children()

        er = HERD()
        ret = er._HERD__check_termset_wrapper(objs)

        self.assertTrue(isinstance(ret[0][0], VectorData))
        self.assertEqual(ret[0][1], 'data')
        self.assertTrue(isinstance(ret[0][2], TermSetWrapper))

    @unittest.skipIf(not LINKML_INSTALLED, "optional LinkML module is not installed")
    def test_add_ref_container_data(self):
        terms = TermSet(term_schema_path='tests/unit/example_test_term_set.yaml')
        er = HERD()
        em = HERDManagerContainer()
        em.external_resources = er

        # create children and add parent
        col1 = VectorData(
            name='Species_1',
            description='...',
            data=TermSetWrapper(value=['Homo sapiens'], termset=terms)
        )
        species = DynamicTable(name='species', description='My species', columns=[col1])

        species.parent = em

        er.add_ref_container(root_container=em)
        self.assertEqual(er.keys.data, [('Homo sapiens',)])
        self.assertEqual(er.entities.data, [('NCBITaxon:9606',
        'https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?mode=Info&id=9606')])
        self.assertEqual(er.objects.data, [(0, col1.object_id, 'VectorData', '', '')])

    @unittest.skipIf(not LINKML_INSTALLED, "optional LinkML module is not installed")
    def test_add_ref_container_attr(self):
        terms = TermSet(term_schema_path='tests/unit/example_test_term_set.yaml')
        er = HERD()
        em = HERDManagerContainer()
        em.external_resources = er

        # create children and add parent
        col1 = VectorData(
            name='Species_1',
            description=TermSetWrapper(value='Homo sapiens', termset=terms),
            data=['Human']
        )
        species = DynamicTable(name='species', description='My species', columns=[col1])

        species.parent = em

        er.add_ref_container(root_container=em)
        self.assertEqual(er.keys.data, [('Homo sapiens',)])
        self.assertEqual(er.entities.data, [('NCBITaxon:9606',
        'https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?mode=Info&id=9606')])
        self.assertEqual(er.objects.data, [(0, col1.object_id, 'VectorData', 'description', '')])

    @unittest.skipIf(not LINKML_INSTALLED, "optional LinkML module is not installed")
    def test_add_ref_termset(self):
        terms = TermSet(term_schema_path='tests/unit/example_test_term_set.yaml')
        er = HERD()
        em = HERDManagerContainer()

        col1 = VectorData(name='Species_Data',
                          description='species from NCBI and Ensemble',
                          data=['Homo sapiens'])

        species = DynamicTable(name='species', description='My species', columns=[col1],)
        species.parent = em

        er.add_ref_termset(
                    container=species,
                    attribute='Species_Data',
                    key='Homo sapiens',
                    termset=terms
                   )
        self.assertEqual(er.keys.data, [('Homo sapiens',)])
        self.assertEqual(er.entities.data, [('NCBITaxon:9606',
        'https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?mode=Info&id=9606')])
        self.assertEqual(er.objects.data, [(0, col1.object_id, 'VectorData', '', '')])

    @unittest.skipIf(not LINKML_INSTALLED, "optional LinkML module is not installed")
    def test_add_ref_termset_data_object_error(self):
        terms = TermSet(term_schema_path='tests/unit/example_test_term_set.yaml')
        er = HERD()

        col1 = VectorData(name='Species_Data',
                          description='species from NCBI and Ensemble',
                          data=['Homo sapiens'])

        with self.assertRaises(ValueError):
            er.add_ref_termset(
                        container=col1,
                        attribute='description',
                        termset=terms
                       )

    @unittest.skipIf(not LINKML_INSTALLED, "optional LinkML module is not installed")
    def test_add_ref_termset_attribute_none(self):
        terms = TermSet(term_schema_path='tests/unit/example_test_term_set.yaml')
        er = HERD()
        em = HERDManagerContainer()

        col1 = VectorData(name='Species_Data',
                          description='species from NCBI and Ensemble',
                          data=['Homo sapiens'])

        species = DynamicTable(name='species', description='My species', columns=[col1],)
        species.parent = em

        er.add_ref_termset(
                    container=species['Species_Data'],
                    termset=terms
                   )
        self.assertEqual(er.keys.data, [('Homo sapiens',)])
        self.assertEqual(er.entities.data, [('NCBITaxon:9606',
        'https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?mode=Info&id=9606')])
        self.assertEqual(er.objects.data, [(0, col1.object_id, 'VectorData', '', '')])

    @unittest.skipIf(not LINKML_INSTALLED, "optional LinkML module is not installed")
    def test_add_ref_termset_data_object_list(self):
        terms = TermSet(term_schema_path='tests/unit/example_test_term_set.yaml')
        er = HERD()
        em = HERDManagerContainer()

        col1 = VectorData(name='Homo sapiens',
                          description='species from NCBI and Ensemble',
                          data=['Homo sapiens'])

        species = DynamicTable(name='species', description='My species', columns=[col1],)
        species.parent = em

        er.add_ref_termset(
                    container=species,
                    attribute='colnames',
                    termset=terms
                   )
        self.assertEqual(er.keys.data, [('Homo sapiens',)])
        self.assertEqual(er.entities.data, [('NCBITaxon:9606',
        'https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?mode=Info&id=9606')])
        self.assertEqual(er.objects.data, [(0, species.object_id, 'DynamicTable', 'colnames', '')])

    @unittest.skipIf(not LINKML_INSTALLED, "optional LinkML module is not installed")
    def test_add_ref_termset_bulk(self):
        terms = TermSet(term_schema_path='tests/unit/example_test_term_set.yaml')
        er = HERD()
        em = HERDManagerContainer()

        col1 = VectorData(name='Species_Data',
                          description='species from NCBI and Ensemble',
                          data=['Homo sapiens', 'Mus musculus'])

        species = DynamicTable(name='species', description='My species', columns=[col1],)
        species.parent = em

        er.add_ref_termset(
                    container=species,
                    attribute='Species_Data',
                    termset=terms
                   )
        self.assertEqual(er.keys.data, [('Homo sapiens',), ('Mus musculus',)])
        self.assertEqual(er.entities.data, [('NCBITaxon:9606',
        'https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?mode=Info&id=9606'),
        ('NCBITaxon:10090',
         'https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?mode=Info&id=10090')])
        self.assertEqual(er.objects.data, [(0, col1.object_id, 'VectorData', '', '')])

    @unittest.skipIf(not LINKML_INSTALLED, "optional LinkML module is not installed")
    def test_add_ref_termset_key_sequence(self):
        terms = TermSet(term_schema_path='tests/unit/example_test_term_set.yaml')
        er = HERD()
        em = HERDManagerContainer()

        col1 = VectorData(name='Species_Data',
                          description='species from NCBI and Ensemble',
                          data=['Homo sapiens', 'Mus musculus', 'Ursus arctos horribilis'])

        species = DynamicTable(name='species', description='My species', columns=[col1],)
        species.parent = em

        er.add_ref_termset(
                    container=species,
                    attribute='Species_Data',
                    key=['Homo sapiens', 'Mus musculus'],
                    termset=terms
                   )
        # the third term of the column is not referenced, so the sequence selected a subset
        self.assertEqual(er.keys.data, [('Homo sapiens',), ('Mus musculus',)])
        self.assertEqual(er.entities.data, [('NCBITaxon:9606',
        'https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?mode=Info&id=9606'),
        ('NCBITaxon:10090',
         'https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?mode=Info&id=10090')])
        self.assertEqual(er.objects.data, [(0, col1.object_id, 'VectorData', '', '')])

    @unittest.skipIf(not LINKML_INSTALLED, "optional LinkML module is not installed")
    def test_add_ref_termset_wrapped_attribute(self):
        terms = TermSet(term_schema_path='tests/unit/example_test_term_set.yaml')
        er = HERD()
        em = HERDManagerContainer()

        col1 = VectorData(name='Species_Data',
                          description='species from NCBI and Ensemble',
                          data=TermSetWrapper(value=['Homo sapiens', 'Mus musculus'], termset=terms))
        col1.parent = em

        er.add_ref_termset(container=col1, attribute='data')
        self.assertEqual(er.keys.data, [('Homo sapiens',), ('Mus musculus',)])
        self.assertEqual(er.entities.data, [('NCBITaxon:9606',
        'https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?mode=Info&id=9606'),
        ('NCBITaxon:10090',
         'https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?mode=Info&id=10090')])
        self.assertEqual(er.objects.data, [(0, col1.object_id, 'VectorData', '', '')])

    @unittest.skipIf(not LINKML_INSTALLED, "optional LinkML module is not installed")
    def test_add_ref_termset_wrapped_scalar(self):
        terms = TermSet(term_schema_path='tests/unit/example_test_term_set.yaml')
        er = HERD()
        em = HERDManagerContainer()

        col1 = VectorData(name='Species_Data',
                          description=TermSetWrapper(value='Mus musculus', termset=terms),
                          data=['Homo sapiens'])
        col1.parent = em

        er.add_ref_termset(container=col1, attribute='description')
        self.assertEqual(er.keys.data, [('Mus musculus',)])
        self.assertEqual(er.entities.data, [('NCBITaxon:10090',
        'https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?mode=Info&id=10090')])

    @unittest.skipIf(not LINKML_INSTALLED, "optional LinkML module is not installed")
    def test_add_ref_termset_no_termset_error(self):
        er = HERD()

        col1 = VectorData(name='Species_Data',
                          description='species from NCBI and Ensemble',
                          data=['Homo sapiens'])

        species = DynamicTable(name='species', description='My species', columns=[col1],)

        with self.assertRaisesWith(ValueError,
                                   "No TermSet was provided and the container/attribute is not wrapped in a "
                                   "TermSetWrapper. Please provide a TermSet."):
            er.add_ref_termset(container=species, attribute='Species_Data')

    @unittest.skipIf(not LINKML_INSTALLED, "optional LinkML module is not installed")
    def test_add_ref_termset_missing_terms(self):
        terms = TermSet(term_schema_path='tests/unit/example_test_term_set.yaml')
        er = HERD()
        em = HERDManagerContainer()

        col1 = VectorData(name='Species_Data',
                          description='species from NCBI and Ensemble',
                          data=['Homo sapiens', 'missing_term'])

        species = DynamicTable(name='species', description='My species', columns=[col1],)
        species.parent = em

        missing_terms = er.add_ref_termset(
                                            container=species,
                                            attribute='Species_Data',
                                            termset=terms
                                           )
        self.assertEqual(er.keys.data, [('Homo sapiens',)])
        self.assertEqual(er.entities.data, [('NCBITaxon:9606',
        'https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?mode=Info&id=9606')])
        self.assertEqual(er.objects.data, [(0, col1.object_id, 'VectorData', '', '')])
        self.assertEqual(missing_terms, {'missing_terms': ['missing_term']})

    @unittest.skipIf(not LINKML_INSTALLED, "optional LinkML module is not installed")
    def test_add_ref_termset_missing_file_error(self):
        terms = TermSet(term_schema_path='tests/unit/example_test_term_set.yaml')
        er = HERD()

        col1 = VectorData(name='Species_Data',
                          description='species from NCBI and Ensemble',
                          data=['Homo sapiens'])

        species = DynamicTable(name='species', description='My species', columns=[col1],)

        with self.assertRaises(ValueError):
            er.add_ref_termset(
                        container=species,
                        attribute='Species_Data',
                        termset=terms
                       )

    def test_get_file_from_container(self):
        file = HERDManagerContainer(name='file')
        container = Container(name='name')
        container.parent = file
        er = HERD()
        retrieved = er._get_file_from_container(container)

        self.assertEqual(file.name, retrieved.name)

    def test_get_file_from_container_file_is_container(self):
        file = HERDManagerContainer(name='file')
        er = HERD()
        retrieved = er._get_file_from_container(file)

        self.assertEqual(file.name, retrieved.name)

    def test_get_file_from_container_nested(self):
        # The file should be resolved even when it is not the direct parent.
        file = HERDManagerContainer(name='file')
        middle = Container(name='middle')
        middle.parent = file
        container = Container(name='name')
        container.parent = middle
        er = HERD()
        retrieved = er._get_file_from_container(container)

        self.assertEqual(file.name, retrieved.name)

    def test_get_file_from_container_no_parent_error(self):
        container = Container(name='name')
        er = HERD()

        msg = ("Could not find the file associated with container 'name'. Please add the container "
               "to the file before adding an external reference.")
        with self.assertRaisesWith(ValueError, msg):
            er._get_file_from_container(container)

    def test_get_file_from_container_no_file_ancestor_error(self):
        # The container has a parent chain, but none of the ancestors is a file.
        middle = Container(name='middle')
        container = Container(name='name')
        container.parent = middle
        er = HERD()

        msg = ("Could not find the file associated with container 'name'. Please add the container "
               "to the file before adding an external reference.")
        with self.assertRaisesWith(ValueError, msg):
            er._get_file_from_container(container)

    def test_get_file_from_container_no_herdmanager_ancestor_error(self):
        # container has a parent chain but no HERDManager ancestor
        parent = Container(name='parent')
        child = Container(name='child')
        child.parent = parent
        er = HERD()

        with self.assertRaises(ValueError):
            er._get_file_from_container(child)

    def test_add_ref(self):
        er = HERD()
        file = HERDManagerContainer(name='file')
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        data.parent = file
        er.add_ref(container=data,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')
        self.assertEqual(er.keys.data, [('key1',)])
        self.assertEqual(er.entities.data, [('entity_id1', 'entity1')])
        self.assertEqual(er.objects.data, [(0, data.object_id, 'Data', '', '')])

    def test_add_ref_default_key_from_scalar_attribute(self):
        # key defaults to the value of a scalar string attribute when not provided
        table = DynamicTable(name='table', description='a table description')
        file = HERDManagerContainer(name='file')
        table.parent = file

        er = HERD()
        er.add_ref(container=table,
                   attribute='description',
                   entity_id='entity_id1',
                   entity_uri='entity1')
        self.assertEqual(er.keys.data, [('a table description',)])
        self.assertEqual(er.objects.data, [(0, table.object_id, 'DynamicTable', 'description', '')])

    def test_add_ref_explicit_key_overrides_attribute_value(self):
        table = DynamicTable(name='table', description='a table description')
        file = HERDManagerContainer(name='file')
        table.parent = file

        er = HERD()
        er.add_ref(container=table,
                   attribute='description',
                   key='explicit',
                   entity_id='entity_id1',
                   entity_uri='entity1')
        self.assertEqual(er.keys.data, [('explicit',)])

    def test_add_ref_default_key_non_scalar_attribute_error(self):
        # a column (non-scalar) attribute cannot supply a key; require it explicitly
        table = DynamicTable(name='table', description='a table description')
        table.add_column(name='col1', description='column')
        table.add_row(id=0, col1='data')
        file = HERDManagerContainer(name='file')
        table.parent = file

        er = HERD()
        with self.assertRaises(ValueError):
            er.add_ref(container=table,
                       attribute='col1',
                       entity_id='entity_id1',
                       entity_uri='entity1')

    def test_get_object_type(self):
        er = HERD()
        file = HERDManagerContainer(name='file')
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        data.parent = file
        er.add_ref(container=data,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')

        df = er.get_object_type(object_type='Data')

        expected_df_data = \
            {'file_object_id': {0: file.object_id},
             'objects_idx': {0: 0},
             'object_id': {0: data.object_id},
             'files_idx': {0: 0},
             'object_type': {0: 'Data'},
             'relative_path': {0: ''},
             'field': {0: ''},
             'keys_idx': {0: 0},
             'key': {0: 'key1'},
             'entities_idx': {0: 0},
             'entity_id': {0: 'entity_id1'},
             'entity_uri': {0: 'entity1'}}
        expected_df = pd.DataFrame.from_dict(expected_df_data)
        expected_df = expected_df.astype({'keys_idx': 'uint32',
                                          'objects_idx': 'uint32',
                                          'files_idx': 'uint32',
                                          'entities_idx': 'uint32'})
        pd.testing.assert_frame_equal(df, expected_df)

    def test_get_object_type_all_instances(self):
        er = HERD()
        file = HERDManagerContainer(name='file')
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        data.parent = file
        er.add_ref(container=data,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')

        df = er.get_object_type(object_type='Data', all_instances=True)

        expected_df_data = \
            {'file_object_id': {0: file.object_id},
             'objects_idx': {0: 0},
             'object_id': {0: data.object_id},
             'files_idx': {0: 0},
             'object_type': {0: 'Data'},
             'relative_path': {0: ''},
             'field': {0: ''},
             'keys_idx': {0: 0},
             'key': {0: 'key1'},
             'entities_idx': {0: 0},
             'entity_id': {0: 'entity_id1'},
             'entity_uri': {0: 'entity1'}}
        expected_df = pd.DataFrame.from_dict(expected_df_data)
        expected_df = expected_df.astype({'keys_idx': 'uint32',
                                          'objects_idx': 'uint32',
                                          'files_idx': 'uint32',
                                          'entities_idx': 'uint32'})
        pd.testing.assert_frame_equal(df, expected_df)

    def test_get_entity(self):
        er = HERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        file = HERDManagerContainer(name='file')
        data.parent = file
        er.add_ref(container=data,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')
        self.assertEqual(er.get_entity(entity_id='entity_id1').idx, 0)
        self.assertEqual(er.get_entity(entity_id='entity_id2'), None)

    def test_get_obj_entities(self):
        er = HERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        file = HERDManagerContainer(name='file')
        data.parent = file
        er.add_ref(container=data,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')

        df = er.get_object_entities(file=file,
                                    container=data)
        expected_df_data = \
            {'entity_id': {0: 'entity_id1'},
             'entity_uri': {0: 'entity1'}}
        expected_df = pd.DataFrame.from_dict(expected_df_data)

        pd.testing.assert_frame_equal(df, expected_df)

    def test_get_obj_entities_hdf5_roundtrip(self):
        """Regression test for #1496: idx columns are read back as numpy unsigned ints.

        After an HDF5 round-trip the objects table's ``files_idx`` (schema dtype ``uint``)
        comes back as a numpy ``uint``. Building an ``Object`` row from it, as
        ``get_object_entities`` does via ``_find_object``, must accept
        the numpy integer rather than rejecting it as not a Python ``int``.
        """
        er = HERD()
        data = Data(name="species", data=['Homo sapiens'])
        file = HERDManagerContainer(name='file')
        data.parent = file
        er.add_ref(container=data,
                   key='Homo sapiens',
                   entity_id='NCBITaxon:9606',
                   entity_uri='http://x')

        path = 'test_HERD_hdf5_roundtrip.h5'
        try:
            with HDF5IO(path, manager=get_manager(), mode='w') as io:
                io.write(er)
            with HDF5IO(path, manager=get_manager(), mode='r') as io:
                read_er = io.read()
                # files_idx is read back as a numpy unsigned int (schema dtype is uint)
                self.assertIsInstance(read_er.objects['files_idx', 0], np.unsignedinteger)
                # the same file and container (matched by object_id) resolve the persisted rows
                df = read_er.get_object_entities(file=file, container=data)
        finally:
            remove_test_file(path)

        expected_df = pd.DataFrame.from_dict(
            {'entity_id': {0: 'NCBITaxon:9606'},
             'entity_uri': {0: 'http://x'}}
        )
        pd.testing.assert_frame_equal(df, expected_df)

    def test_get_obj_entities_file_none_container(self):
        er = HERD()
        file = HERDManagerContainer()
        er.add_ref(container=file,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')
        df = er.get_object_entities(container=file)

        expected_df_data = \
            {'entity_id': {0: 'entity_id1'},
             'entity_uri': {0: 'entity1'}}
        expected_df = pd.DataFrame.from_dict(expected_df_data)

        pd.testing.assert_frame_equal(df, expected_df)

    def test_get_obj_entities_file_none_not_container_nested(self):
        er = HERD()
        file = HERDManagerContainer()
        child = Container(name='child')

        child.parent = file

        er.add_ref(container=child,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')
        df = er.get_object_entities(container=child)

        expected_df_data = \
            {'entity_id': {0: 'entity_id1'},
             'entity_uri': {0: 'entity1'}}
        expected_df = pd.DataFrame.from_dict(expected_df_data)

        pd.testing.assert_frame_equal(df, expected_df)

    def test_get_obj_entities_file_none_not_container_deep_nested(self):
        er = HERD()
        file = HERDManagerContainer()
        child = Container(name='child')
        nested_child = Container(name='nested_child')

        child.parent = file
        nested_child.parent = child

        er.add_ref(container=nested_child,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')
        df = er.get_object_entities(container=nested_child)

        expected_df_data = \
            {'entity_id': {0: 'entity_id1'},
             'entity_uri': {0: 'entity1'}}
        expected_df = pd.DataFrame.from_dict(expected_df_data)

        pd.testing.assert_frame_equal(df, expected_df)

    def test_get_obj_entities_file_none_error(self):
        er = HERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        file = HERDManagerContainer(name='file')
        data.parent = file
        er.add_ref(container=data,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')
        # A container that is not in any file cannot have its file resolved.
        unparented = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        with self.assertRaises(ValueError):
            _ = er.get_object_entities(container=unparented)

    def test_get_obj_entities_attribute(self):
        table = DynamicTable(name='table', description='table')
        table.add_column(name='col1', description="column")
        table.add_row(id=0, col1='data')

        file = HERDManagerContainer(name='file')
        table.parent = file

        er = HERD()
        er.add_ref(container=table,
                   attribute='col1',
                   key='key1',
                   entity_id='entity_0',
                   entity_uri='entity_0_uri')
        df = er.get_object_entities(file=file,
                                    container=table,
                                    attribute='col1')

        expected_df_data = \
            {'entity_id': {0: 'entity_0'},
             'entity_uri': {0: 'entity_0_uri'}}
        expected_df = pd.DataFrame.from_dict(expected_df_data)

        pd.testing.assert_frame_equal(df, expected_df)

    def test_get_obj_entities_non_datatype_attribute(self):
        # a reference added with a non-DataType attribute (stored with a computed relative_path)
        # must be retrievable with the same attribute
        table = DynamicTable(name='table', description='table')
        table.add_column(name='col1', description="column")
        table.add_row(id=0, col1='data')

        file = HERDManagerContainer(name='file')
        table.parent = file

        er = HERD()
        er.add_ref(container=table,
                   attribute='description',
                   key='key1',
                   entity_id='entity_0',
                   entity_uri='entity_0_uri')
        df = er.get_object_entities(file=file,
                                    container=table,
                                    attribute='description')

        expected_df_data = \
            {'entity_id': {0: 'entity_0'},
             'entity_uri': {0: 'entity_0_uri'}}
        expected_df = pd.DataFrame.from_dict(expected_df_data)

        pd.testing.assert_frame_equal(df, expected_df)

    def test_to_and_from_zip(self):
        er = HERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        file = HERDManagerContainer(name='file')
        data.parent = file
        er.add_ref(container=data,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')
        er.to_zip(path='./HERD.zip')

        er_read = HERD.from_zip(path='./HERD.zip')
        HERD.assert_external_resources_equal(er_read, er, check_dtype=False)

        self.remove_er_files()

    def test_to_and_from_zip_in_directory(self):
        herd = self.setUpContainer()
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'HERD.zip'
            herd.to_zip(path=str(path))

            read = HERD.from_zip(path=str(path))
            HERD.assert_external_resources_equal(read, herd, check_dtype=False)
            with zipfile.ZipFile(path) as archive:
                self.assertEqual(archive.namelist(), [f'{child.name}.tsv' for child in herd.children])
            self.assertCountEqual(path.parent.iterdir(), [path])

    def test_zip_operations_preserve_sibling_tables(self):
        herd = self.setUpContainer()
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'HERD.zip'
            sibling = path.with_name('keys.tsv')
            sibling.write_text('existing data', encoding='utf-8')

            herd.to_zip(path=str(path))
            self.assertEqual(sibling.read_text(encoding='utf-8'), 'existing data')
            with zipfile.ZipFile(path, 'a') as archive:
                archive.writestr('backup/keys.tsv', 'unrelated nested table')
            read = HERD.from_zip(path=str(path))
            HERD.assert_external_resources_equal(read, herd, check_dtype=False)
            self.assertEqual(sibling.read_text(encoding='utf-8'), 'existing data')
            self.assertCountEqual(path.parent.iterdir(), [path, sibling])

    def test_from_zip_with_legacy_member_paths(self):
        herd = self.setUpContainer()
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'HERD.zip'
            with zipfile.ZipFile(path, 'w') as archive:
                for child in herd.children:
                    data = child.to_dataframe().to_csv(sep='\t', index=False)
                    archive.writestr(f'old/path/{child.name}.tsv', data)
                archive.writestr('unrelated.txt', 'ignored')

            read = HERD.from_zip(path=str(path))
            HERD.assert_external_resources_equal(read, herd, check_dtype=False)
            self.assertCountEqual(path.parent.iterdir(), [path])

    def test_from_zip_rejects_ambiguous_legacy_table(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'HERD.zip'
            with zipfile.ZipFile(path, 'w') as archive:
                archive.writestr('first/keys.tsv', 'key\nfirst\n')
                archive.writestr('second/keys.tsv', 'key\nsecond\n')

            with self.assertRaisesRegex(ValueError, 'Multiple archive members match the HERD table'):
                HERD.from_zip(path=str(path))

    def test_from_zip_rejects_duplicate_root_table(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'HERD.zip'
            with zipfile.ZipFile(path, 'w') as archive:
                archive.writestr('keys.tsv', 'key\nfirst\n')
                with self.assertWarnsRegex(UserWarning, 'Duplicate name'):
                    archive.writestr('keys.tsv', 'key\nsecond\n')

            with self.assertRaisesRegex(ValueError, 'Multiple archive members match the HERD table'):
                HERD.from_zip(path=str(path))

    def test_from_zip_with_type_map(self):
        er = HERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        file = HERDManagerContainer(name='file')
        data.parent = file
        er.add_ref(container=data,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')
        er.to_zip(path='./HERD.zip')

        type_map = get_type_map()
        er_read = HERD.from_zip(path='./HERD.zip', type_map=type_map)
        self.assertIs(er_read.type_map, type_map)

        self.remove_er_files()

    def test_from_zip_uses_cls(self):
        class SubHERD(HERD):
            pass

        er = SubHERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        file = HERDManagerContainer(name='file')
        data.parent = file
        er.add_ref(container=data,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')
        er.to_zip(path='./HERD.zip')

        er_read = SubHERD.from_zip(path='./HERD.zip')
        self.assertIsInstance(er_read, SubHERD)

        self.remove_er_files()

    def test_get_zip_directory(self):
        er = HERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        file = HERDManagerContainer(name='file')
        data.parent = file
        er.add_ref(container=data,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')

        er.to_zip(path='./HERD.zip')
        er.to_zip(path='HERD2.zip')

        d1 = er.get_zip_directory('./HERD.zip')
        d2 = er.get_zip_directory('HERD2.zip')

        self.assertEqual(d1,d2)

        self.remove_er_files()

    def test_to_and_from_zip_unrecognized_column_error(self):
        """Test that from_zip raises an error for a table with a column that is not in the table spec"""
        er = HERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        file = HERDManagerContainer(name='file')
        data.parent = file
        er.add_ref(container=data,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')
        er.to_zip(path='./HERD.zip')

        self.child_tsv(external_resources=er)

        df = er.entities.to_dataframe()
        df['extra_column'] = 10  # EntityTable has no such column
        df.to_csv('./entities.tsv', sep='\t', index=False)

        self.zip_child(zip_file='HERD.zip')

        msg = r"unrecognized column\(s\) \{'extra_column'\} for table class EntityTable"
        with self.assertRaisesRegex(ValueError, msg):
            _ = HERD.from_zip(path='./HERD.zip')

        self.remove_er_files()

    def test_to_and_from_zip_entity_key_value_error_key(self):
        er = HERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        file = HERDManagerContainer(name='file')
        data.parent = file
        er.add_ref(container=data,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')
        er.to_zip(path='./HERD.zip')

        self.child_tsv(external_resources=er)

        df = er.entity_keys.to_dataframe()
        df.at[0, ('keys_idx')] = 10  # Change key_ix 0 to 10
        df.to_csv('./entity_keys.tsv', sep='\t', index=False)

        self.zip_child(zip_file='HERD.zip')

        msg = "Key Index out of range in EntityKeyTable. Please check for alterations."
        with self.assertRaisesWith(ValueError, msg):
            _ = HERD.from_zip(path='./HERD.zip')

        self.remove_er_files()

    def test_to_and_from_zip_entity_key_value_error_entity(self):
        er = HERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        file = HERDManagerContainer(name='file')
        data.parent = file
        er.add_ref(container=data,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')
        er.to_zip(path='./HERD.zip')

        self.child_tsv(external_resources=er)

        df = er.entity_keys.to_dataframe()
        df.at[0, ('entities_idx')] = 10  # Change entities_idx 0 to 10
        df.to_csv('./entity_keys.tsv', sep='\t', index=False)

        self.zip_child(zip_file='HERD.zip')

        msg = "Entity Index out of range in EntityTable. Please check for alterations."
        with self.assertRaisesWith(ValueError, msg):
            _ = HERD.from_zip(path='./HERD.zip')

        self.remove_er_files()

    def test_to_and_from_zip_object_value_error(self):
        er = HERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        file = HERDManagerContainer(name='file')
        data.parent = file
        er.add_ref(container=data,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')
        er.to_zip(path='./HERD.zip')

        self.child_tsv(external_resources=er)

        df = er.objects.to_dataframe()
        df.at[0, ('files_idx')] = 10  # Change key_ix 0 to 10
        df.to_csv('./objects.tsv', sep='\t', index=False)

        self.zip_child(zip_file='HERD.zip')

        msg = "File_ID Index out of range in ObjectTable. Please check for alterations."
        with self.assertRaisesWith(ValueError, msg):
            _ = HERD.from_zip(path='./HERD.zip')

        self.remove_er_files()

    def test_to_and_from_zip_object_keys_object_idx_value_error(self):
        er = HERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        file = HERDManagerContainer(name='file')
        data.parent = file
        er.add_ref(container=data,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')
        er.to_zip(path='./HERD.zip')

        self.child_tsv(external_resources=er)

        df = er.object_keys.to_dataframe()
        df.at[0, ('objects_idx')] = 10  # Change key_ix 0 to 10
        df.to_csv('./object_keys.tsv', sep='\t', index=False)

        self.zip_child(zip_file='HERD.zip')

        msg = "Object Index out of range in ObjectKeyTable. Please check for alterations."
        with self.assertRaisesWith(ValueError, msg):
            _ = HERD.from_zip(path='./HERD.zip')

        self.remove_er_files()

    def test_to_and_from_zip_object_keys_key_idx_value_error(self):
        er = HERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        file = HERDManagerContainer(name='file')
        data.parent = file
        er.add_ref(container=data,
                   key='key1',
                   entity_id='entity_id1',
                   entity_uri='entity1')
        er.to_zip(path='./HERD.zip')

        self.child_tsv(external_resources=er)

        df = er.object_keys.to_dataframe()
        df.at[0, ('keys_idx')] = 10  # Change key_ix 0 to 10
        df.to_csv('./object_keys.tsv', sep='\t', index=False)

        self.zip_child(zip_file='HERD.zip')

        msg = "Key Index out of range in ObjectKeyTable. Please check for alterations."
        with self.assertRaisesWith(ValueError, msg):
            _ = HERD.from_zip(path='./HERD.zip')

        self.remove_er_files()

    def test_add_ref_two_keys(self):
        er = HERD()
        file_1 = HERDManagerContainer(name='file')
        file_2 = HERDManagerContainer(name='file')
        ref_container_1 = Container(name='Container_1')
        ref_container_2 = Container(name='Container_2')
        ref_container_1.parent = file_1
        ref_container_2.parent = file_2
        er.add_ref(container=ref_container_1,
                   key='key1',
                   entity_id="id11",
                   entity_uri='url11')
        er.add_ref(container=ref_container_2,
                   key='key2',
                   entity_id="id12",
                   entity_uri='url21')

        self.assertEqual(er.keys.data, [('key1',), ('key2',)])
        self.assertEqual(er.entities.data, [('id11', 'url11'), ('id12', 'url21')])

        self.assertEqual(er.objects.data, [(0, ref_container_1.object_id, 'Container', '', ''),
                                           (1, ref_container_2.object_id, 'Container', '', '')])

    def test_add_ref_same_key_diff_objfield(self):
        er = HERD()
        file_1 = HERDManagerContainer(name='file')
        file_2 = HERDManagerContainer(name='file')
        ref_container_1 = Container(name='Container_1')
        ref_container_2 = Container(name='Container_2')
        ref_container_1.parent = file_1
        ref_container_2.parent = file_2
        er.add_ref(container=ref_container_1,
                   key='key1',
                   entity_id="id11",
                   entity_uri='url11')
        er.add_ref(container=ref_container_2,
                   key='key1',
                   entity_id="id12",
                   entity_uri='url21')

        self.assertEqual(er.keys.data, [('key1',), ('key1',)])
        self.assertEqual(er.entities.data, [('id11', 'url11'), ('id12', 'url21')])
        self.assertEqual(er.objects.data, [(0, ref_container_1.object_id, 'Container', '', ''),
                                           (1, ref_container_2.object_id, 'Container', '', '')])

    def test_add_ref_same_keyname(self):
        er = HERD()
        file_1 = HERDManagerContainer(name='file')
        file_2 = HERDManagerContainer(name='file')
        file_3 = HERDManagerContainer(name='file')
        ref_container_1 = Container(name='Container_1')
        ref_container_2 = Container(name='Container_2')
        ref_container_3 = Container(name='Container_2')
        ref_container_1.parent = file_1
        ref_container_2.parent = file_2
        ref_container_3.parent = file_3
        er.add_ref(container=ref_container_1,
                   key='key1',
                   entity_id="id11",
                   entity_uri='url11')
        er.add_ref(container=ref_container_2,
                   key='key1',
                   entity_id="id12",
                   entity_uri='url21')
        er.add_ref(container=ref_container_3,
                   key='key1',
                   entity_id="id13",
                   entity_uri='url31')
        self.assertEqual(er.keys.data, [('key1',), ('key1',), ('key1',)])
        self.assertEqual(
            er.entities.data,
            [('id11', 'url11'),
             ('id12', 'url21'),
             ('id13', 'url31')])
        self.assertEqual(er.objects.data, [(0, ref_container_1.object_id, 'Container', '', ''),
                                           (1, ref_container_2.object_id, 'Container', '', ''),
                                           (2, ref_container_3.object_id, 'Container', '', '')])

    def test_object_key_unqiueness(self):
        er = HERD()
        data = Data(name='data_name', data=np.array([('Mus musculus', 9, 81.0), ('Homo sapien', 3, 27.0)],
                    dtype=[('species', 'U14'), ('age', 'i4'), ('weight', 'f4')]))
        file = HERDManagerContainer(name='file')
        data.parent = file

        er.add_ref(container=data,
                   key='Mus musculus',
                   entity_id='NCBI:txid10090',
                   entity_uri='https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?id=10090')
        existing_key = er.get_key('Mus musculus')
        er.add_ref(container=data,
                   key=existing_key,
                   entity_id='entity2',
                   entity_uri='entity_uri2')
        self.assertEqual(er.object_keys.data, [(0, 0)])

    def test_object_key_existing_key_new_object(self):
        er = HERD()
        data_1 = Data(name='data_name', data=np.array([('Mus musculus', 9, 81.0), ('Homo sapien', 3, 27.0)],
                    dtype=[('species', 'U14'), ('age', 'i4'), ('weight', 'f4')]))

        data_2 = Data(name='data_name', data=np.array([('Mus musculus', 9, 81.0), ('Homo sapien', 3, 27.0)],
                    dtype=[('species', 'U14'), ('age', 'i4'), ('weight', 'f4')]))
        file_1 = HERDManagerContainer(name='file')
        file_2 = HERDManagerContainer(name='file')
        data_1.parent = file_1
        data_2.parent = file_2

        er.add_ref(container=data_1,
                   key='Mus musculus',
                   entity_id='NCBI:txid10090',
                   entity_uri='https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?id=10090')
        existing_key = er.get_key('Mus musculus')
        er.add_ref(container=data_2,
                   key=existing_key,
                   entity_id='entity2',
                   entity_uri='entity_uri2')
        self.assertEqual(er.object_keys.data, [(0, 0), (1, 0)])

    def test_reuse_key_string(self):
        # With the key and entity existing, the EntityKeyTable should not have duplicates
        er = HERD()
        data_1 = Data(name='data_name',
                      data=np.array([('Mus musculus', 9, 81.0), ('Homo sapien', 3, 27.0), ('mouse', 3, 27.0)],
                      dtype=[('species', 'U14'), ('age', 'i4'), ('weight', 'f4')]))
        file = HERDManagerContainer(name='file')
        data_1.parent = file

        er.add_ref(container=data_1,
                   key='Mus musculus',
                   entity_id='NCBI:txid10090',
                   entity_uri='https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?id=10090')
        er.add_ref(container=data_1,
                   key='Mus musculus',
                   entity_id='NCBI:txid10090')

        self.assertEqual(er.entity_keys.data, [(0, 0)])

    def test_add_ref_same_call_twice(self):
        # Repeating the same add_ref call is a no-op: the ObjectKeyTable
        # should not gain a duplicate row
        er = HERD()
        data_1 = Data(name='data_name',
                      data=np.array([('Mus musculus', 9, 81.0), ('Homo sapien', 3, 27.0)],
                      dtype=[('species', 'U14'), ('age', 'i4'), ('weight', 'f4')]))
        file = HERDManagerContainer(name='file')
        data_1.parent = file

        call = dict(container=data_1,
                    key='Mus musculus',
                    entity_id='NCBI:txid10090',
                    entity_uri='https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?id=10090')
        er.add_ref(**call)
        er.add_ref(**call)

        self.assertEqual(er.object_keys.data, [(0, 0)])
        self.assertEqual(len(er.to_dataframe()), 1)

    def test_resuse_entity_different_key(self):
        # The EntityKeyTable should have two rows: same entity_idx, but different key_idx
        er = HERD()
        data_1 = Data(name='data_name', data=np.array([('Mus musculus', 9, 81.0), ('Homo sapien', 3, 27.0)],
                    dtype=[('species', 'U14'), ('age', 'i4'), ('weight', 'f4')]))

        data_2 = Data(name='data_name', data=np.array([('Mus musculus', 9, 81.0), ('Homo sapien', 3, 27.0)],
                    dtype=[('species', 'U14'), ('age', 'i4'), ('weight', 'f4')]))
        file_1 = HERDManagerContainer(name='file')
        file_2 = HERDManagerContainer(name='file')
        data_1.parent = file_1
        data_2.parent = file_2

        er.add_ref(container=data_1,
                   key='Mus musculus',
                   entity_id='NCBI:txid10090',
                   entity_uri='https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?id=10090')
        er.add_ref(container=data_2,
                   key='mouse',
                   entity_id='NCBI:txid10090')
        self.assertEqual(er.entity_keys.data, [(0, 0), (0, 1)])

    def test_reuse_key_reuse_entity_new(self):
        er = HERD()
        data_1 = Data(name='data_name', data=np.array([('Mus musculus', 9, 81.0), ('Homo sapien', 3, 27.0)],
                    dtype=[('species', 'U14'), ('age', 'i4'), ('weight', 'f4')]))

        data_2 = Data(name='data_name', data=np.array([('Mus musculus', 9, 81.0), ('Homo sapien', 3, 27.0)],
                    dtype=[('species', 'U14'), ('age', 'i4'), ('weight', 'f4')]))
        file_1 = HERDManagerContainer(name='file')
        file_2 = HERDManagerContainer(name='file')
        data_1.parent = file_1
        data_2.parent = file_2

        er.add_ref(container=data_1,
                   key='Mus musculus',
                   entity_id='NCBI:txid10090',
                   entity_uri='https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?id=10090')
        er.add_ref(container=data_1,
                   key='Mice',
                   entity_id='entity_2',
                   entity_uri='entity_2_uri')
        existing_key = er.get_key('Mus musculus')
        er.add_ref(container=data_2,
                   key=existing_key,
                   entity_id='entity_2')

        self.assertEqual(er.entity_keys.data, [(0, 0), (1, 1), (1, 0)])

    def test_entity_uri_error(self):
        er = HERD()
        data_1 = Data(name='data_name', data=np.array([('Mus musculus', 9, 81.0), ('Homo sapien', 3, 27.0)],
                    dtype=[('species', 'U14'), ('age', 'i4'), ('weight', 'f4')]))
        file = HERDManagerContainer(name='file')
        data_1.parent = file
        with self.assertRaises(ValueError):
            er.add_ref(container=data_1,
                       key='Mus musculus',
                       entity_id='NCBI:txid10090')

    def test_entity_uri_warning_on_mismatch(self):
        # providing a *different* entity_uri for an existing entity_id warns and keeps the existing uri
        er = HERD()
        data_1 = Data(name='data_name', data=np.array([('Mus musculus', 9, 81.0), ('Homo sapien', 3, 27.0)],
                    dtype=[('species', 'U14'), ('age', 'i4'), ('weight', 'f4')]))

        data_2 = Data(name='data_name', data=np.array([('Mus musculus', 9, 81.0), ('Homo sapien', 3, 27.0)],
                    dtype=[('species', 'U14'), ('age', 'i4'), ('weight', 'f4')]))
        file_1 = HERDManagerContainer(name='file')
        file_2 = HERDManagerContainer(name='file')
        data_1.parent = file_1
        data_2.parent = file_2

        existing_uri = 'https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?id=10090'
        er.add_ref(container=data_1,
                   key='Mus musculus',
                   entity_id='NCBI:txid10090',
                   entity_uri=existing_uri)
        existing_key = er.get_key('Mus musculus')
        msg = ("The provided entity_uri 'https://example.com/different' does not match the existing "
               "entity_uri '%s' for entity_id 'NCBI:txid10090'. The existing entity_uri is kept."
               % existing_uri)
        with self.assertWarnsWith(UserWarning, msg):
            er.add_ref(container=data_2,
                       key=existing_key,
                       entity_id='NCBI:txid10090',
                       entity_uri='https://example.com/different')
        # the existing entity is reused (not duplicated) and its uri is unchanged
        self.assertEqual(er.entities.data, [('NCBI:txid10090', existing_uri)])

    def test_entity_uri_no_warning_when_same(self):
        # re-passing the *same* entity_uri for an existing entity_id does not warn and does not duplicate
        er = HERD()
        data_1 = Data(name='data_name', data=np.array([('Mus musculus', 9, 81.0), ('Homo sapien', 3, 27.0)],
                    dtype=[('species', 'U14'), ('age', 'i4'), ('weight', 'f4')]))

        data_2 = Data(name='data_name', data=np.array([('Mus musculus', 9, 81.0), ('Homo sapien', 3, 27.0)],
                    dtype=[('species', 'U14'), ('age', 'i4'), ('weight', 'f4')]))
        file_1 = HERDManagerContainer(name='file')
        file_2 = HERDManagerContainer(name='file')
        data_1.parent = file_1
        data_2.parent = file_2

        uri = 'https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?id=10090'
        er.add_ref(container=data_1,
                   key='Mus musculus',
                   entity_id='NCBI:txid10090',
                   entity_uri=uri)
        existing_key = er.get_key('Mus musculus')
        with warnings.catch_warnings():
            warnings.simplefilter("error")  # any warning becomes an error
            er.add_ref(container=data_2,
                       key=existing_key,
                       entity_id='NCBI:txid10090',
                       entity_uri=uri)
        # the entity table is still normalized (a single row), no duplicate added
        self.assertEqual(er.entities.data, [('NCBI:txid10090', uri)])

    def test_key_without_entity_error(self):
        er = HERD()
        data_1 = Data(name='data_name', data=np.array([('Mus musculus', 9, 81.0), ('Homo sapien', 3, 27.0)],
                    dtype=[('species', 'U14'), ('age', 'i4'), ('weight', 'f4')]))
        file = HERDManagerContainer(name='file')
        data_1.parent = file

        er.add_ref(container=data_1,
                   key='Mus musculus',
                   entity_id='NCBI:txid10090',
                   entity_uri='https://www.ncbi.nlm.nih.gov/Taxonomy/Browser/wwwtax.cgi?id=10090')
        key = er._add_key('key')
        with self.assertRaises(ValueError):
            er.add_ref(container=data_1,
                       key=key,
                       entity_id='entity1')

    def test_find_or_add_object_add(self):
        # for a missing object, _find_or_add_object adds the object and its file entry and returns the new row
        er = HERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        file = HERDManagerContainer(name='file')
        obj = er._find_or_add_object(file, data, '', '')
        self.assertEqual(len(er.files), 1)
        self.assertEqual(er.files['file_object_id', 0], file.object_id)
        self.assertEqual(len(er.objects), 1)
        self.assertEqual(obj.idx, 0)
        self.assertEqual(er.objects['object_id', 0], data.object_id)
        self.assertEqual(er.objects['relative_path', 0], '')
        self.assertEqual(er.objects['field', 0], '')

    def test_find_or_add_object_reuses_existing(self):
        # a second call for the same file/object returns the existing row rather than adding a duplicate
        er = HERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        file = HERDManagerContainer(name='file')
        first = er._find_or_add_object(file, data, '', '')
        second = er._find_or_add_object(file, data, '', '')
        self.assertEqual(first.idx, second.idx)
        self.assertEqual(len(er.objects), 1)

    def test_find_object_disambiguates_by_file(self):
        # the same object_id under two different files (e.g. a copied, modified file) resolves per file
        er = HERD()
        data = Data(name="species", data=['Homo sapiens'])
        file1 = HERDManagerContainer(name='file1')
        file2 = HERDManagerContainer(name='file2')
        er._add_file(file1.object_id)
        er._add_file(file2.object_id)
        obj1 = er._add_object(files_idx=0, container=data, relative_path='', field='')
        obj2 = er._add_object(files_idx=1, container=data, relative_path='', field='')

        self.assertEqual(er._find_object(file1, data, '', '').idx, obj1.idx)
        self.assertEqual(er._find_object(file2, data, '', '').idx, obj2.idx)

    def test_find_or_add_object_multi_files(self):
        er = HERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        file = HERDManagerContainer(name='file')
        er._add_file(file.object_id)
        er._add_file(file.object_id)

        # adding the missing object hits the duplicate-file guard
        with self.assertRaises(ValueError):
            er._find_or_add_object(file, data, '', '')

    def test_find_object_multi_error(self):
        er = HERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        file = HERDManagerContainer(name='file')
        er._add_file(file.object_id)
        er._add_object(files_idx=0, container=data, relative_path='', field='')
        er._add_object(files_idx=0, container=data, relative_path='', field='')
        with self.assertRaises(ValueError):
            er._find_object(file, data, '', '')

    def test_find_object_not_in_obj_table(self):
        # _find_object returns None when no object matches; callers turn None into an error
        er = HERD()
        data = Data(name="species", data=['Homo sapiens', 'Mus musculus'])
        self.assertIsNone(er._find_object(HERDManagerContainer(name='file'), data, '', ''))

    def test_add_ref_attribute(self):
        # Test to make sure the attribute object is being used for the id
        # for the external reference.
        table = DynamicTable(name='table', description='table')
        table.add_column(name='col1', description="column")
        table.add_row(id=0, col1='data')

        file = HERDManagerContainer(name='file')
        table.parent = file

        er = HERD()
        er.add_ref(container=table,
                   attribute='id',
                   key='key1',
                   entity_id='entity_0',
                   entity_uri='entity_0_uri')

        self.assertEqual(er.keys.data, [('key1',)])
        self.assertEqual(er.entities.data, [('entity_0', 'entity_0_uri')])
        self.assertEqual(er.objects.data, [(0, table.id.object_id, 'ElementIdentifiers', '', '')])

    def test_add_ref_column_as_attribute(self):
        # Test to make sure the attribute object is being used for the id
        # for the external reference.
        table = DynamicTable(name='table', description='table')
        table.add_column(name='col1', description="column")
        table.add_row(id=0, col1='data')

        file = HERDManagerContainer(name='file')
        table.parent = file

        er = HERD()
        er.add_ref(container=table,
                   attribute='col1',
                   key='key1',
                   entity_id='entity_0',
                   entity_uri='entity_0_uri')

        self.assertEqual(er.keys.data, [('key1',)])
        self.assertEqual(er.entities.data, [('entity_0', 'entity_0_uri')])
        self.assertEqual(er.objects.data, [(0, table['col1'].object_id, 'VectorData', '', '')])

    def test_add_ref_compound_data(self):
        er = HERD()

        data = Data(
            name='data_name',
            data=np.array(
                [('Mus musculus', 9, 81.0), ('Homo sapiens', 3, 27.0)],
                dtype=[('species', 'U14'), ('age', 'i4'), ('weight', 'f4')]))
        file = HERDManagerContainer(name='file')
        data.parent = file
        er.add_ref(container=data,
                   field='species',
                   key='Mus musculus',
                   entity_id='NCBI:txid10090',
                   entity_uri='entity_0_uri')

        self.assertEqual(er.keys.data, [('Mus musculus',)])
        self.assertEqual(er.entities.data, [('NCBI:txid10090', 'entity_0_uri')])
        self.assertEqual(er.objects.data, [(0, data.object_id, 'Data', '', 'species')])


class TestHERDNestedAttributes(TestCase):

    def setUp(self):
        self.attr1 = AttributeSpec(name='attr1', doc='a string attribute', dtype='text')
        self.attr2 = AttributeSpec(name='attr2', doc='an integer attribute', dtype='int')
        self.attr3 = AttributeSpec(name='attr3', doc='an integer attribute', dtype='int')
        self.bar_spec = GroupSpec(
            doc='A test group specification with a data type',
            data_type_def='Bar',
            datasets=[
                DatasetSpec(
                    doc='a dataset',
                    dtype='int',
                    name='data',
                    attributes=[self.attr2]
                )
            ],
            attributes=[self.attr1])

        specs = [self.bar_spec]
        containers = {'Bar': Bar}
        self.type_map = create_test_type_map(specs, containers)
        self.spec_catalog = self.type_map.namespace_catalog.get_namespace(CORE_NAMESPACE).catalog

        self.cls = self.type_map.get_dt_container_cls(self.bar_spec.data_type)
        self.bar = self.cls(name='bar', data=[1], attr1='attr1', attr2=1)
        obj_mapper_bar = self.type_map.get_map(self.bar)
        obj_mapper_bar.map_spec('attr2', spec=self.attr2)

    def test_add_ref_nested(self):
        table = DynamicTable(name='table', description='table')
        table.add_column(name='col1', description="column")
        table.add_row(id=0, col1='data')

        file = HERDManagerContainer(name='file')
        table.parent = file

        er = HERD()
        er.add_ref(container=table,
                   attribute='description',
                   key='key1',
                   entity_id='entity_0',
                   entity_uri='entity_0_uri')
        self.assertEqual(er.keys.data, [('key1',)])
        self.assertEqual(er.entities.data, [('entity_0', 'entity_0_uri')])
        self.assertEqual(er.objects.data, [(0, table.object_id, 'DynamicTable', 'description', '')])

    def test_add_ref_deep_nested(self):
        file = HERDManagerContainer(name='file')
        self.bar.parent = file
        er = HERD(type_map=self.type_map)
        er.add_ref(container=self.bar,
                   attribute='attr2',
                   key='key1',
                   entity_id='entity_0',
                   entity_uri='entity_0_uri')
        self.assertEqual(er.objects.data[0][3], 'data/attr2', '')


class TestHERDGetKey(TestCase):

    def setUp(self):
        self.er = HERD()

    def test_get_key_multiple(self):
        file_1 = HERDManagerContainer(name='file')
        container_1 = Container(name='Container')
        container_1.parent = file_1
        file_2 = HERDManagerContainer(name='file')
        container_2 = Container(name='Container')
        container_2.parent = file_2
        self.er.add_ref(container=container_1,
                        key='key1',
                        entity_id="id11",
                        entity_uri='url11')
        self.er.add_ref(container=container_2,
                        key='key1',
                        entity_id="id12",
                        entity_uri='url21')

        keys = self.er.get_key(key_name='key1')
        self.assertIsInstance(keys[0], Key)
        self.assertIsInstance(keys[1], Key)
        self.assertEqual(keys[0].idx, 0)
        self.assertEqual(keys[1].idx, 1)

    def test_get_key(self):
        file = HERDManagerContainer(name='file')
        container = Container(name='Container')
        container.parent = file
        self.er.add_ref(container=container,
                        key='key1',
                        entity_id="id11",
                        entity_uri='url11')

        key = self.er.get_key(key_name='key1')
        self.assertIsInstance(key, Key)
        self.assertEqual(key.idx, 0)

    def test_get_key_bad_arg(self):
        file = HERDManagerContainer(name='file')
        container = Container(name='Container')
        container.parent = file
        self.er.add_ref(container=container,
                        key='key1',
                        entity_id="id11",
                        entity_uri='url11')

        with self.assertRaises(ValueError):
            self.er.get_key(key_name='key2')

    def test_get_key_file_container_provided(self):
        file = HERDManagerContainer()
        container1 = Container(name='Container')
        container1.parent = file
        container2 = Container(name='Container')
        container2.parent = file
        self.er.add_ref(container=container1,
                        key='key1',
                        entity_id="id11",
                        entity_uri='url11')
        self.er.add_ref(container=container2,
                        key='key1',
                        entity_id="id12",
                        entity_uri='url21')

        key = self.er.get_key(key_name='key1', container=container1, file=file)
        self.assertIsInstance(key, Key)
        self.assertEqual(key.idx, 0)

    def test_get_key_no_file_container_provided(self):
        file = HERDManagerContainer()
        self.er.add_ref(container=file, key='key1', entity_id="id11", entity_uri='url11')

        key = self.er.get_key(key_name='key1', container=file)
        self.assertIsInstance(key, Key)
        self.assertEqual(key.idx, 0)

    def test_get_key_no_file_nested_container_provided(self):
        file = HERDManagerContainer()
        container1 = Container(name='Container')

        container1.parent = file
        self.er.add_ref(container=container1,
                        key='key1',
                        entity_id="id11",
                        entity_uri='url11')

        key = self.er.get_key(key_name='key1', container=container1)
        self.assertIsInstance(key, Key)
        self.assertEqual(key.idx, 0)

    def test_get_key_no_file_deep_nested_container_provided(self):
        file = HERDManagerContainer()
        container1 = Container(name='Container1')
        container2 = Container(name='Container2')

        container1.parent = file
        container2.parent = container1

        self.er.add_ref(container=container2,
                        key='key1',
                        entity_id="id11",
                        entity_uri='url11')

        key = self.er.get_key(key_name='key1', container=container2)
        self.assertIsInstance(key, Key)
        self.assertEqual(key.idx, 0)

    def test_get_key_no_file_error(self):
        file = HERDManagerContainer()
        container1 = Container(name='Container')
        container1.parent = file
        self.er.add_ref(container=container1,
                        key='key1',
                        entity_id="id11",
                        entity_uri='url11')

        # A container that is not in any file cannot have its file resolved. This is its own distinct
        # error, separate from a container that is in a file but has no entry in the object table.
        unparented = Container(name='Container')
        msg = ("Could not find the file associated with container 'Container'. Please add the container "
               "to the file before adding an external reference.")
        with self.assertRaisesWith(ValueError, msg):
            _ = self.er.get_key(key_name='key1', container=unparented)

    def test_get_key_no_key_found(self):
        file = HERDManagerContainer()
        container1 = Container(name='Container')
        container1.parent = file
        self.er.add_ref(container=container1,
                        key='key1',
                        entity_id="id11",
                        entity_uri='url11')

        msg = "No key found with that container."
        with self.assertRaisesWith(ValueError, msg):
            _ = self.er.get_key(key_name='key2', container=container1, file=file)

    def test_get_key_container_not_in_table(self):
        # a container that has never been added must raise a clear error rather than failing
        # while resolving the (non-existent) object's idx
        file = HERDManagerContainer()
        container1 = Container(name='Container')
        container1.parent = file

        msg = "Object not in Object Table."
        with self.assertRaisesWith(ValueError, msg):
            _ = self.er.get_key(key_name='key1', container=container1, file=file)


class TestHERDNamespace(TestCase):
    """Test that HERD is registered in the hdmf-common namespace."""

    def test_herd_in_common_namespace(self):
        tm = get_type_map()
        dt = tm.namespace_catalog.get_spec(HDMF_COMMON_NAMESPACE, 'HERD')
        self.assertIsNotNone(dt)
