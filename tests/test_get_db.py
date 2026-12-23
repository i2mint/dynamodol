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
