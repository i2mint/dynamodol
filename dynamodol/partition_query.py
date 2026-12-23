"""Stores for filtered data sets"""

from boto3.dynamodb.conditions import Key, Attr
from dataclasses import dataclass, field
from typing import Any

from dynamodol.base import (
    paginated,
    paginated_count,
    DynamoDbBaseReader,
    DynamoDbBasePersister,
    db_defaults,
    is_no_such_key_error,
    get_item_or_raise,
    raise_if_nothing_was_deleted,
)


class NoSuchKeyError(KeyError):
    pass


valid_key_operators = ["begins_with", "between", "gt", "gte", "lt", "lte"]
valid_attr_operators = [
    *valid_key_operators,
    "contains",
    "ne",
    "exists",
    "not_exists",
    "is_in",
    "size",
]
valid_size_operators = ["gt", "gte", "lt", "lte", "between", "is_in"]


def _apply_filter_method(filter_obj, operator, value):
    filter_method = getattr(filter_obj, operator[1:])
    if operator == "$between":
        if len(value) != 2:
            raise ValueError(
                f"Values for the $between operator must be iterables of length 2 (received {value})."
            )
        return filter_method(*value)
    return filter_method(value)


def _mk_query_from_dict_val(attr_or_key, query_val, is_key=False):
    """Transforms a MongoDB-like query dict into a DynamoDB Key or Attr condition object.
    Cannot currently handle any $and or $or conditions.

    :param attr_or_key: The name of the attribute or key
    :param query_val: The value to filter by; either a primitive to filter for equality, or a dict containing a logical operator
    :param is_key: Whether to create a Key condition

    TODO: handle complex logical expressions
    """
    filter_obj = Key(attr_or_key) if is_key else Attr(attr_or_key)
    if isinstance(query_val, (str, int, float, bool)):
        return filter_obj.eq(query_val)

    operator, value = list(query_val.items())[0]

    # for compatibility with MongoDB syntax
    if operator == "$in":
        operator = "$is_in"
    valid_operator_list = valid_key_operators if is_key else valid_attr_operators
    if operator[1:] not in valid_operator_list:
        raise ValueError(
            f"Operator {operator} is not valid for {'key' if is_key else 'attribute'} queries."
        )
    if operator == "$exists":
        if value is False:
            return filter_obj.not_exists()
        else:
            return filter_obj.exists()
    if operator == "$size":
        filter_obj = filter_obj.size()
        if isinstance(value, int):
            return filter_obj.eq(value)
        else:
            size_operator, size_value = list(value.items())[0]
            if size_operator[1:] not in valid_size_operators:
                raise ValueError(
                    f"Operator {size_operator} is not valid for size queries."
                )
            return _apply_filter_method(filter_obj, size_operator, size_value)
    return _apply_filter_method(filter_obj, operator, value)


# TODO unused; delete it, or use it?
# def _mk_attr_query_from_split_string(raw_query, attr_def):
#     """Make an attribute query from a raw query in the format [operator, *args]
#     """
#     operator = raw_query[0]
#     if operator not in valid_attr_operators:
#         raise ValueError(f'{operator} is not a valid attribute query operator.')
#     attr_method = getattr(attr_def, operator)
#     if operator == 'size':
#         return _mk_attr_query_from_split_string(raw_query[1:], attr_method())
#     if operator == 'exists' and raw_query[1] is False:
#         operator = 'not_exists'
#     if operator in ['exists', 'not_exists']:
#         return attr_method()
#     if len(raw_query) > 3 or len(raw_query) < 2 or \
#             (len(raw_query) == 3 and raw_query[0] != 'between') or \
#             (len(raw_query) == 2 and raw_query[0] == 'between'):
#         raise ValueError(
#             'attr_query must include an operator and one value, or the "between" operator and two values, separated by spaces')
#     return attr_method(*raw_query[1:])


@dataclass
class DynamoDbQueryReader(DynamoDbBaseReader):
    """Reads from a filtered subset of a DynamoDB table.

    Every query must include the partition key (the first key field).

    >>> from dynamodol.base import load_sample_data
    >>> load_sample_data()

    Querying on the partition key and sort key
    >>> query_reader = DynamoDbQueryReader(query={'partitionkey': 'part1', 'sortkey': '04-03'})
    >>> list(query_reader)
    [('part1', '04-03')]

    Querying on a partition and arbitrary attribute key.
    >>> query_reader = DynamoDbQueryReader(query={'partitionkey': 'part1', 'data': 'a'})
    >>> list(query_reader)
    [('part1', '01-01'), ('part1', '01-04')]
    >>> query_reader[('part1', '01-04')]

    A more complex query. Note that numerical values and numerical comparisons are not yet supported.
    >>> query = {'partitionkey': 'part2', 'sortkey': {'$gt': '02-01'}, 'moredata': {'$contains': 'r'}}
    >>> query_reader = DynamoDbQueryReader(query=query)
    >>> list(query_reader)
    [('part2', '03-02'), ('part2', '04-03')]
    """

    query: Any = field(default=None)
    key_query: Any = field(default=None)
    attr_query: Any = field(default=None)

    def __post_init__(self):
        DynamoDbBaseReader.__post_init__(self)
        if isinstance(self.query, dict):
            if not self.key_query:
                if self.partition_key in self.query:
                    self.key_query = Key(self.partition_key).eq(
                        self.query[self.partition_key]
                    )
                    if self.sort_key in self.query:
                        self.key_query = self.key_query & _mk_query_from_dict_val(
                            self.sort_key, self.query[self.sort_key], is_key=True
                        )
                else:
                    self.key_query = None
            if not self.attr_query:
                for attr, val in self.query.items():
                    if attr == self.partition_key or (
                        self.key_query and attr == self.sort_key
                    ):
                        continue
                    if attr not in self.key_fields:
                        new_query = _mk_query_from_dict_val(attr, val)
                        if self.attr_query:
                            self.attr_query = self.attr_query & new_query
                        else:
                            self.attr_query = new_query

    @property
    def filter_kwargs(self):
        result = {}
        if self.key_query:
            result["KeyConditionExpression"] = self.key_query
        if self.attr_query:
            result["FilterExpression"] = self.attr_query
        return result

    def __contains__(self, k):
        """Whether the query gives ``k`` (``GetItem`` takes no filter, so it is run)."""
        return any(k == key for key in self)

    def _scan_records(self, projection):
        return list(paginated(self.table.query, **self.filter_kwargs, **projection))

    def __iter__(self):
        for record in paginated(
            self.table.query, **self.filter_kwargs, **self._keys_expression
        ):
            yield self.format_get_key(record)

    def __len__(self):
        return paginated_count(self.table.query, **self.filter_kwargs, Select="COUNT")


@dataclass
class DynamoDbPartitionReader(DynamoDbQueryReader):
    """Reads from a partition of a DynamoDB table.

    >>> from dynamodol.base import load_sample_data
    >>> load_sample_data()
    >>> partition_reader = DynamoDbPartitionReader(partition='part1')
    >>> list(partition_reader)
    [('part1', '01-01'),
     ('part1', '01-02'),
     ('part1', '01-03'),
     ('part1', '01-04'),
     ('part1', '02-01'),
     ('part1', '03-02'),
     ('part1', '04-03'),
     ('part1', 'sort2')]
    >>> partition_reader[('part1', '01-01')]
    """

    partition: str = field(default=None)
    _no_such_key_error = NoSuchKeyError  # this module's, as before

    def __post_init__(self):
        DynamoDbQueryReader.__post_init__(self)
        if not self.partition:
            self.partition = db_defaults["partition"]
        if len(self.key_fields) != 2:
            raise ValueError(
                "DynamoDbPartitionReader must have a composite key of length 2 in the format (partition_key, sort_key)"
            )
        self.key_query = Key(self.partition_key).eq(self.partition)

    def format_get_key(self, item):
        """TODO: replace with _id_of_key, etc."""
        return item[self.sort_key]

    def _primary_key(self, k) -> dict:
        return {self.partition_key: self.partition, self.sort_key: k}

    def __contains__(self, k):
        """As the base reader: one ``GetItem``. But the query is run if it filters on
        attributes, or in a subclass from elsewhere, which may have narrowed it."""
        is_ours = type(self).__module__.partition(".")[0] == __name__.partition(".")[0]
        if self.attr_query or not is_ours:
            return super().__contains__(k)
        return DynamoDbBaseReader.__contains__(self, k)


@dataclass
class DynamoDbPrefixReader(DynamoDbPartitionReader):
    """Reads from a partition of a DynamoDB table, with the sort key filtered by a prefix.

    >>> from dynamodol.base import load_sample_data
    >>> load_sample_data()
    >>> prefix_reader = DynamoDbPrefixReader(key_fields=('partitionkey', 'sortkey'), table_name='sorted_table', partition='part1', prefix='01')
    >>> list(prefix_reader)
    [('part1', '01-01'),
     ('part1', '01-02'),
     ('part1', '01-03'),
     ('part1', '01-04')]
    """

    prefix: str = field(default="")

    def __post_init__(self):
        DynamoDbPartitionReader.__post_init__(self)
        self.key_query = Key(self.partition_key).eq(self.partition) & Key(
            self.sort_key
        ).begins_with(self.prefix)

    def format_get_key(self, item):
        """TODO: replace with _id_of_key, etc."""
        return item[self.sort_key][len(self.prefix) :]

    def _primary_key(self, k) -> dict:
        try:
            return {
                self.partition_key: self.partition,
                self.sort_key: self.prefix + k,
            }
        except TypeError as e:  # a non-str key cannot carry the prefix
            raise NoSuchKeyError(f"Key not found: {k}") from e


class DynamoDbPartitionPersister(DynamoDbBasePersister, DynamoDbPartitionReader):
    def __setitem__(self, k, v):
        key = {self.partition_key: self.partition, self.sort_key: k}
        if isinstance(v, str):
            v = (v,)
        if isinstance(v, dict):
            val = v
        else:
            val = {att: key for att, key in zip(self.data_fields, v)}

        self.table.put_item(Item={**key, **val})

    def __delitem__(self, k):
        key = {self.partition_key: self.partition, self.sort_key: k}
        try:
            response = self.table.delete_item(Key=key, ReturnValues="ALL_OLD")
        except Exception as e:
            if is_no_such_key_error(e):
                raise NoSuchKeyError(f"Key not found: {k}") from e
            raise
        raise_if_nothing_was_deleted(response, k, error_cls=NoSuchKeyError)
