"""Regression tests for offline resolution of the bundled Draft 4 schemas."""

import copy
import socket
from urllib import request

import pytest
import requests
from jsonschema.exceptions import RefResolutionError

from ckanext.datajson.helpers import get_validator


SCHEMA_BASE = 'https://project-open-data.cio.gov/v1.1/schema/'
SCHEMA_VARIANTS = [
    ('federal-v1.1', 'dataset.json'),
    ('non-federal-v1.1', 'dataset-non-federal.json'),
]


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    """Catch both jsonschema HTTP backends and any actual socket access."""
    def reject(*args, **kwargs):
        pytest.fail('Schema validation attempted network access')

    monkeypatch.setattr(requests, 'get', reject)
    monkeypatch.setattr(requests.sessions.Session, 'request', reject)
    monkeypatch.setattr(request, 'urlopen', reject)
    monkeypatch.setattr(socket, 'socket', reject)


@pytest.fixture
def dataset():
    return {
        'title': 'Schema regression fixture',
        'description': 'Synthetic metadata for offline validation.',
        'identifier': 'schema-regression',
        'accessLevel': 'public',
        'modified': '2020-01-01',
        'keyword': ['test'],
        'bureauCode': ['015:11'],
        'programCode': ['015:001'],
        'publisher': {
            'name': 'Child',
            'subOrganizationOf': {
                'name': 'Parent',
                'subOrganizationOf': {'name': 'Root'},
            },
        },
        'contactPoint': {
            'fn': 'Synthetic contact',
            'hasEmail': 'mailto:contact@example.com',
        },
        'distribution': [{
            'downloadURL': 'https://example.com/data.csv',
            'mediaType': 'text/csv',
        }],
    }


def catalog(dataset):
    return {'conformsTo': SCHEMA_BASE.rstrip('/'), 'dataset': [dataset]}


def error_validators(errors):
    """Include failures wrapped by anyOf in the federal schema."""
    validators = set()
    for error in errors:
        validators.add(error.validator)
        validators.update(error_validators(error.context))
    return validators


@pytest.mark.parametrize('schema_type,dataset_level', SCHEMA_VARIANTS)
@pytest.mark.parametrize('catalog_level', [False, True])
def test_nested_publisher_validates_offline(schema_type, dataset_level, catalog_level, dataset):
    level = 'catalog.json' if catalog_level else dataset_level
    validator = get_validator(schema_type, level)
    instance = catalog(dataset) if catalog_level else dataset

    assert list(validator.iter_errors(instance)) == []
    # Reusing the validator must not leave the resolver in an embedded scope.
    assert list(validator.iter_errors(instance)) == []


@pytest.mark.parametrize('schema_type,dataset_level', SCHEMA_VARIANTS)
def test_bundled_schema_ids_are_registered(schema_type, dataset_level):
    validator = get_validator(schema_type, 'catalog.json')
    store = validator.resolver.store
    dataset_schema = store[SCHEMA_BASE + dataset_level]

    assert store[SCHEMA_BASE + 'catalog.json'] == validator.schema
    for definition in dataset_schema['definitions'].values():
        if 'id' in definition:
            assert store[definition['id'].rstrip('#')] is definition


@pytest.mark.parametrize('scheme', ['http', 'https'])
@pytest.mark.parametrize('fragment', ['', '#/definitions/unknown'])
@pytest.mark.parametrize('level', ['dataset.json', 'catalog.json'])
def test_unknown_remote_reference_fails_closed(scheme, fragment, level):
    validator = get_validator(level=level)
    unknown_schema = {'$ref': scheme + '://example.com/unknown-schema.json' + fragment}

    with pytest.raises(RefResolutionError, match='Remote schema resolution is disabled'):
        list(validator.iter_errors({}, unknown_schema))


@pytest.mark.parametrize('schema_type,dataset_level', SCHEMA_VARIANTS)
@pytest.mark.parametrize('catalog_level', [False, True])
def test_invalid_parent_is_rejected_offline(schema_type, dataset_level, catalog_level, dataset):
    dataset['publisher']['subOrganizationOf']['subOrganizationOf'] = {}
    validator = get_validator(schema_type, 'catalog.json' if catalog_level else dataset_level)
    errors = list(validator.iter_errors(catalog(dataset) if catalog_level else dataset))

    assert any(error.validator == 'required' and error.instance == {} for error in errors)


@pytest.mark.parametrize('schema_type,dataset_level', SCHEMA_VARIANTS)
@pytest.mark.parametrize('catalog_level', [False, True])
@pytest.mark.parametrize('invalid_field,expected_validator', [
    ('title', 'required'),
    ('contactPoint', 'type'),
    ('distribution', 'required'),
])
def test_existing_dataset_constraints(schema_type, dataset_level, catalog_level,
                                      invalid_field, expected_validator, dataset):
    instance = copy.deepcopy(dataset)
    if invalid_field == 'title':
        del instance['title']
    elif invalid_field == 'contactPoint':
        instance['contactPoint']['fn'] = 123
    else:
        del instance['distribution'][0]['mediaType']
    validator = get_validator(schema_type, 'catalog.json' if catalog_level else dataset_level)
    errors = list(validator.iter_errors(catalog(instance) if catalog_level else instance))

    assert expected_validator in error_validators(errors)
    if catalog_level:
        assert all(list(error.absolute_path)[:2] == ['dataset', 0] for error in errors)


@pytest.mark.parametrize('schema_type,dataset_level', SCHEMA_VARIANTS)
def test_catalog_required_fields(schema_type, dataset_level):
    errors = list(get_validator(schema_type, 'catalog.json').iter_errors({}))

    assert {error.validator for error in errors} == {'required'}
    assert len(errors) == 2


@pytest.mark.parametrize('schema_type,dataset_level', SCHEMA_VARIANTS)
def test_catalog_uri_format(schema_type, dataset_level, dataset):
    instance = catalog(dataset)
    instance['describedBy'] = 'not a URI'
    errors = list(get_validator(schema_type, 'catalog.json').iter_errors(instance))

    assert any(error.validator == 'format' and list(error.path) == ['describedBy'] for error in errors)


@pytest.mark.parametrize('validator_schema', ['', 'non-federal'])
def test_harvester_nested_publisher_validates_offline(validator_schema, dataset):
    from ckanext.datajson.datajson import DatasetHarvesterBase

    harvester = DatasetHarvesterBase()
    assert harvester._validate_dataset(validator_schema, '1.1', dataset) == ''


@pytest.mark.parametrize('validator_schema', ['', 'non-federal'])
def test_harvester_validation_error_message(validator_schema, dataset):
    from ckanext.datajson.datajson import DatasetHarvesterBase

    dataset['publisher']['subOrganizationOf']['subOrganizationOf'] = {}
    message = DatasetHarvesterBase()._validate_dataset(validator_schema, '1.1', dataset)

    assert message.startswith('Identifier: schema-regression; Title: Schema regression fixture; ')
    assert '1 Error(s) Found.' in message
    assert "'name' is a required property" in message


@pytest.mark.parametrize('validator_schema,schema_version,schema_type,level', [
    ('', '1.1', 'federal-v1.1', 'dataset.json'),
    ('non-federal', '1.1', 'non-federal-v1.1', 'dataset-non-federal.json'),
    ('', '1.0', '', 'single_entry.json'),
    ('non-federal', '1.0', 'non-federal', 'single_entry.json'),
])
def test_harvester_uses_shared_validator(monkeypatch, validator_schema, schema_version,
                                         schema_type, level):
    from ckanext.datajson import datajson

    shared_get_validator = datajson.get_validator
    calls = []

    def record_get_validator(selected_type, selected_level):
        calls.append((selected_type, selected_level))
        return shared_get_validator(selected_type, selected_level)

    monkeypatch.setattr(datajson, 'get_validator', record_get_validator)
    message = datajson.DatasetHarvesterBase()._validate_dataset(validator_schema, schema_version, {})

    assert calls == [(schema_type, level)]
    assert message.startswith('Identifier: Unknown; Title: Unknown; ')
    assert 'Error(s) Found.' in message
