"""``get_db`` passes the endpoint and the region it is given, and defaults to a local server."""

import pytest

import dynamodol.base as base
from dynamodol import get_db


@pytest.fixture
def resource_kwargs(monkeypatch):
    seen = []

    def fake_resource(service, **kwargs):
        seen.append((service, kwargs))
        return kwargs

    monkeypatch.setattr(base.boto3, "resource", fake_resource)
    return seen


def test_endpoint_and_region_are_both_passed(resource_kwargs):
    get_db(region_name="us-east-1", endpoint_url="http://localhost:8000")
    assert resource_kwargs == [
        (
            "dynamodb",
            {"region_name": "us-east-1", "endpoint_url": "http://localhost:8000"},
        )
    ]


def test_with_neither_the_local_server_is_used(resource_kwargs):
    get_db()
    assert resource_kwargs == [("dynamodb", {"endpoint_url": "http://localhost:8000"})]


def test_a_region_alone_uses_the_default_aws_endpoint(resource_kwargs):
    get_db(region_name="eu-west-1")
    assert resource_kwargs == [("dynamodb", {"region_name": "eu-west-1"})]


def test_an_endpoint_alone_is_used(resource_kwargs):
    get_db(endpoint_url="http://dynamo.local:9000")
    assert resource_kwargs == [
        ("dynamodb", {"endpoint_url": "http://dynamo.local:9000"})
    ]


def test_credentials_are_passed(resource_kwargs):
    get_db(aws_access_key_id="id", aws_secret_access_key="secret", region_name="r")
    ((_, kwargs),) = resource_kwargs
    assert kwargs["aws_access_key_id"] == "id"
    assert kwargs["aws_secret_access_key"] == "secret"
    assert "endpoint_url" not in kwargs


LOCAL = "http://localhost:8000"
OTHER = "http://dynamo.local:9000"


@pytest.mark.parametrize(
    "given, expected",
    [
        ({}, {"endpoint_url": LOCAL}),
        ({"region_name": "r"}, {"region_name": "r"}),
        ({"endpoint_url": OTHER}, {"endpoint_url": OTHER}),
        (
            {"region_name": "r", "endpoint_url": OTHER},
            {"region_name": "r", "endpoint_url": OTHER},
        ),
        ({"endpoint_url": None}, {"endpoint_url": None}),  # boto3 picks the endpoint
        ({"region_name": "r", "endpoint_url": None}, {"region_name": "r"}),
        ({"region_name": "r", "endpoint_url": ""}, {"region_name": "r"}),
        (
            {
                "aws_access_key_id": "i",
                "aws_secret_access_key": "s",
                "aws_session_token": "t",
                "region_name": "r",
                "endpoint_url": OTHER,
            },
            {
                "region_name": "r",
                "endpoint_url": OTHER,
                "aws_access_key_id": "i",
                "aws_secret_access_key": "s",
                "aws_session_token": "t",
            },
        ),
    ],
)
def test_what_boto3_receives(resource_kwargs, given, expected):
    get_db(**given)
    assert resource_kwargs == [("dynamodb", expected)]


def test_mk_db_forwards_to_get_db(resource_kwargs):
    from dynamodol.base import DynamoDbBaseReader

    DynamoDbBaseReader.mk_db(region_name="r", endpoint_url=OTHER)
    assert resource_kwargs == [
        ("dynamodb", {"region_name": "r", "endpoint_url": OTHER})
    ]
