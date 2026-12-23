"""``k in store`` reads one item, and says what iterating would. No AWS needed."""

from decimal import Decimal, Inexact

import pytest
from dol import KeyCodecs, filt_iter

from dynamodol import DynamoDbBasePersister, DynamoDbPartitionPersister
from dynamodol.partition_query import DynamoDbPrefixReader, DynamoDbQueryReader
from test_offline import FakeDb, FakeTable, _client_error

ITEMS = [{"key": f"k{i}", "value": str(i)} for i in range(5)]
PAIRS = [{"pkey": p, "skey": s, "value": p + s} for p in "ab" for s in ("x1", "y1")]


def _store(cls=DynamoDbBasePersister, items=ITEMS, key_fields=("key",), **kwargs):
    get_error = kwargs.pop("get_error", None)
    table = FakeTable(items, get_error=get_error)
    kwargs = dict(table_name="t", key_fields=key_fields, data_fields=("value",)) | kwargs
    return cls(db=FakeDb(table), **kwargs), table


def _operations(table):
    return [operation for operation, _ in table.calls]


def test_one_item_is_read():
    s, table = _store()
    assert "k3" in s and "nope" not in s
    assert _operations(table) == ["get_item"] * 2


@pytest.mark.parametrize("key", ["k1", ("k1",), ("k1", "x"), {"key": "k1"}, None, 3])
def test_same_answer_as_iterating(key):
    s, _ = _store()
    assert (key in s) == (key in list(s))


@pytest.mark.parametrize("key", [("a", "x1"), ("a", "zz"), ("a",), "a", ["a", "x1"]])
def test_same_answer_as_iterating_with_a_sort_key(key):
    s, _ = _store(items=PAIRS, key_fields=("pkey", "skey"))
    assert (key in s) == (key in list(s))


def test_wrapped_stores_read_one_item_and_keep_their_scope():
    s, table = _store()
    prefixed = KeyCodecs.prefixed("k")(s)
    assert "3" in prefixed and "k3" not in prefixed
    assert "k3" not in filt_iter(s, filt=lambda k: k == "k1")
    assert "scan" not in _operations(table)


def test_a_partition_and_a_prefix_read_one_item():
    kwargs = dict(items=PAIRS, key_fields=("pkey", "skey"), partition="a")
    s, table = _store(DynamoDbPartitionPersister, **kwargs)
    assert "x1" in s and "zz" not in s
    p, prefix_table = _store(DynamoDbPrefixReader, prefix="x", **kwargs)
    assert "1" in p and "x1" not in p and 5 not in p
    assert {*_operations(table), *_operations(prefix_table)} == {"get_item"}


@pytest.mark.parametrize("cls", [DynamoDbQueryReader, DynamoDbPartitionPersister])
def test_a_filter_still_applies(cls):
    query = {"pkey": "a", "value": {"$gt": "ax"}}
    scope = {"partition": "a"} if cls is DynamoDbPartitionPersister else {}
    s, table = _store(
        cls, items=PAIRS, key_fields=("pkey", "skey"), query=query, **scope
    )
    table.query = lambda **kwargs: {"Items": PAIRS[1:2]}  # what the filter leaves
    kept, left_out = ("a", "y1"), ("a", "x1")
    if cls is DynamoDbPartitionPersister:
        kept, left_out = kept[1], left_out[1]
    assert kept in s and left_out not in s


def test_a_subclass_that_narrows_the_iteration_is_respected():
    class Narrow(DynamoDbBasePersister):
        def __iter__(self):
            return (k for k in super().__iter__() if k != "k1")

    s, _ = _store(Narrow)
    assert "k2" in s and "k1" not in s


def test_a_key_that_boto3_cannot_send_is_looked_for_by_iterating():
    s, _ = _store(
        items=[{"pkey": "a", "skey": 5, "value": "A"}],
        key_fields=("pkey", "skey"),
        get_error=TypeError("Float types are not supported"),
    )
    assert ("a", 5.0) in s and ("a", 5.5) not in s


def test_a_number_as_the_only_key_is_found():
    s, _ = _store(items=[{"key": Decimal(5), "value": "A"}])
    assert 5 in s and Decimal(5) in s and 6 not in s


def test_a_number_that_boto3_refuses_is_absent():
    inexact = Inexact("too many digits")
    s, _ = _store(items=PAIRS, key_fields=("pkey", "skey"), get_error=inexact)
    assert ("a", 10**40 + 1) not in s


def test_a_subclass_that_narrows_the_query_is_respected():
    class OnlyX(DynamoDbPartitionPersister):
        def __iter__(self):  # the fake table applies no filter: do it here
            return (k for k in super().__iter__() if k.startswith("x"))

    class ByQuery(DynamoDbPrefixReader):
        """Narrows only ``key_query``, so its keys are those the query gives."""

    kwargs = dict(items=PAIRS, key_fields=("pkey", "skey"), partition="a")
    s, _ = _store(OnlyX, **kwargs)
    assert "x1" in s and "y1" not in s
    s, table = _store(ByQuery, **kwargs)
    table.query = lambda **_: {"Items": PAIRS[:1]}
    assert "x1" in s and "y1" not in s


def test_a_backend_failure_is_not_an_absent_key():
    s, _ = _store(get_error=_client_error("ThrottlingException", "GetItem"))
    with pytest.raises(Exception, match="Throttling"):
        "k1" in s
    s, _ = _store(get_error=_client_error("ValidationException", "GetItem"))
    assert "" not in s
