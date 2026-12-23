> built 2026-12-23 15:09 UTC from b1eb3ca (master) · dynamodol 0.1.16. Details: build_info.json

# index.html.md

# dynamodol

dynamodb (through boto3) with a simple (dict-like or list-like) interface

To install:	`pip install dynamodol`

Note for contributors and agents: the key/value transforms live in the persister (`dynamodol/base.py`). Moving them into dol hooks via a `DynamoDbStore(Store)` wrapper is an available option, not done until a use appears; see [#7](https://github.com/i2mint/dynamodol/issues/7) and reopen it as soon as there is one.

A basic DynamoDb via Boto3 persister demo:

```python
>>> s = DynamoDbPersister()
>>> k = {'key': '777'} # Each collection will happily accept user-defined _key values.
>>> v = {'val': 'bar'}
>>> for _key in s:
...     del s[_key]
...
>>> k in s
False
>>> len(s)
0
>>> s[k] = v
>>> len(s)
1
>>> s[k]
{'val': 'bar'}
>>> s.get(k)
{'val': 'bar'}
>>> s.get({'not': 'a key'}, {'default': 'val'})  # testing s.get with default
{'default': 'val'}
>>> list(s.values())
[{'val': 'bar'}]
>>> k in s  # testing __contains__ again
True
>>> del s[k]
>>> len(s)
0
>>> s = DynamoDbPersister(table_name='dynamodol2', key_fields=('name',))
>>> for _key in s:
...   del s[_key]
>>> len(s)
0
>>> s[{'name': 'guido'}] = {'yob': 1956, 'proj': 'python', 'bdfl': False}
>>> s[{'name': 'guido'}]
{'proj': 'python', 'yob': Decimal('1956'), 'bdfl': False}
>>> s[{'name': 'vitalik'}] = {'yob': 1994, 'proj': 'ethereum', 'bdfl': True}
>>> s[{'name': 'vitalik'}]
{'proj': 'ethereum', 'yob': Decimal('1994'), 'bdfl': True}
>>> for key, val in s.items():
...   print(f"{key}: {val}")
{'name': 'vitalik'}: {'proj': 'ethereum', 'yob': Decimal('1994'), 'bdfl': True}
{'name': 'guido'}: {'proj': 'python', 'yob': Decimal('1956'), 'bdfl': False}
```


# api.html.md

# API reference

| [`dynamodol`](_autosummary/dynamodol.html.md#module-dynamodol)   | Exports   |
|-------------------------------------------------------------------------------|-----------|


# _autosummary/dynamodol.html.md

# dynamodol

Exports

### Modules

| [`base`](_autosummary/dynamodol.base.html.md#module-dynamodol.base)                       | DynamoDB (through boto3) with a simple (dict-like or list-like) interface   |
|---------------------------------------------------------------------------------------------------|-----------------------------------------------------------------------------|
| [`partition_query`](_autosummary/dynamodol.partition_query.html.md#module-dynamodol.partition_query) | Stores for filtered data sets                                               |


# _autosummary/dynamodol.base.html.md

# dynamodol.base

DynamoDB (through boto3) with a simple (dict-like or list-like) interface

### Module Attributes

| [`NO_SUCH_KEY_ERROR_CODES`](_autosummary/dynamodol.base.html.md#dynamodol.base.NO_SUCH_KEY_ERROR_CODES)             | Backend error codes that mean "the requested key does not exist".                                                                                                     |
|--------------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| [`KEY_CANNOT_NAME_AN_ITEM_ERROR_CODES`](_autosummary/dynamodol.base.html.md#dynamodol.base.KEY_CANNOT_NAME_AN_ITEM_ERROR_CODES) | Backend error codes that mean "this key cannot name an item" (wrong type, empty string, wrong arity for the key schema): such a key is absent, not a backend failure. |

### Functions

| `decimal_to_float`(x)                                                                              |                                                                                                                   |
|----------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------|
| [`get_db`](_autosummary/dynamodol.base.html.md#dynamodol.base.get_db)([aws_access_key_id, ...])                  | A boto3 `dynamodb` resource.                                                                                      |
| [`get_item_or_raise`](_autosummary/dynamodol.base.html.md#dynamodol.base.get_item_or_raise)(table, key, k, \*[, error_cls]) | `table.get_item(Key=key)`'s `Item`, raising `error_cls` only if it is absent.                                     |
| [`is_no_such_key_error`](_autosummary/dynamodol.base.html.md#dynamodol.base.is_no_such_key_error)(error)                       | Tell whether `error` reports a missing key.                                                                       |
| [`load_sample_data`](_autosummary/dynamodol.base.html.md#dynamodol.base.load_sample_data)()                                | For supporting doctests                                                                                           |
| [`paginated`](_autosummary/dynamodol.base.html.md#dynamodol.base.paginated)(call, /, \*\*kwargs)                    | Yield the `Items` of a `scan`/`query` across *all* its pages.                                                     |
| [`paginated_count`](_autosummary/dynamodol.base.html.md#dynamodol.base.paginated_count)(call, /, \*\*kwargs)              | The `Count` of a `Select='COUNT'` `scan`/`query` summed over all its pages.                                       |
| [`raise_if_nothing_was_deleted`](_autosummary/dynamodol.base.html.md#dynamodol.base.raise_if_nothing_was_deleted)(...[, error_cls])    | Raise `NoSuchKeyError` if a `ReturnValues='ALL_OLD'` delete removed nothing.                                      |
| [`scan_items`](_autosummary/dynamodol.base.html.md#dynamodol.base.scan_items)(store)                                 | Iterate `(key, value)` pairs of a dynamodol store.                                                                |
| [`scan_values`](_autosummary/dynamodol.base.html.md#dynamodol.base.scan_values)(store)                                | Iterate the values of a dynamodol store (see `scan_items`: a wrapped store is iterated with its own `.values()`). |
| [`set_db_defaults`](_autosummary/dynamodol.base.html.md#dynamodol.base.set_db_defaults)(new_defaults)                     | Sets global defaults for dynamodol so stores can be created without explicitly passing table details every time.  |

### Classes

| [`DynamoDbBasePersister`](_autosummary/dynamodol.base.html.md#dynamodol.base.DynamoDbBasePersister)([db, table_name, ...])   | A basic DynamoDb persister.           |
|-------------------------------------------------------------------------------------------------|---------------------------------------|
| [`DynamoDbBaseReader`](_autosummary/dynamodol.base.html.md#dynamodol.base.DynamoDbBaseReader)([db, table_name, ...])      | A basic key-value reader for DynamoDb |

### Exceptions

| [`NoSuchKeyError`](_autosummary/dynamodol.base.html.md#dynamodol.base.NoSuchKeyError)   |    |
|-------------------------------------------------------------------|----|

### *class* dynamodol.base.DynamoDbBasePersister(db=None, table_name=None, key_fields=None, data_fields=None, exclude_keys_on_read=True)

Bases: [`DynamoDbBaseReader`](_autosummary/dynamodol.base.html.md#dynamodol.base.DynamoDbBaseReader), `KvPersister`

A basic DynamoDb persister.

```pycon
>>> s = DynamoDbBasePersister(table_name=DFLT_TABLE_NAME, key_fields=DFLT_KEY_FIELDS, data_fields=())
>>> k = '777' # Each collection will happily accept user-defined _key values.
>>> v = {'val': 'bar'}
>>> for _key in s:
...     del s[_key]
...
>>> k in s
False
>>> len(s)
0
>>> s[k] = v
>>> len(s)
1
>>> s[k]
{'val': 'bar'}
>>> s.get(k)
{'val': 'bar'}
>>> s.get('does_not_exist', {'default': 'val'})  # testing s.get with default
{'default': 'val'}
>>> list(s.values())
[{'val': 'bar'}]
>>> k in s  # testing __contains__ again
True
>>> del s[k]
>>> len(s)
0
>>> s = DynamoDbPersister(table_name='dynamodol2', key_fields=('name',))
>>> for _key in s:
...   del s[_key]
>>> len(s)
0
>>> s['guido'] = {'yob': 1956, 'proj': 'python', 'bdfl': False}
>>> s['guido']
{'proj': 'python', 'yob': Decimal('1956'), 'bdfl': False}
>>> s['vitalik'] = {'yob': 1994, 'proj': 'ethereum', 'bdfl': True}
>>> s['vitalik']
{'proj': 'ethereum', 'yob': Decimal('1994'), 'bdfl': True}
>>> for key, val in s.items():
...   print(f"{key}: {val}")
'vitalik': {'proj': 'ethereum', 'yob': Decimal('1994'), 'bdfl': True}
'guido': {'proj': 'python', 'yob': Decimal('1956'), 'bdfl': False}
```

### *class* dynamodol.base.DynamoDbBaseReader(db=None, table_name=None, key_fields=None, data_fields=None, exclude_keys_on_read=True)

Bases: `KvReader`

A basic key-value reader for DynamoDb

All properties will be filled in by defaults if not provided.

* **Property db:**
  A boto3 DynamoDB resource object.
* **Property table_name:**
  The name of the table to access.
* **Property key_fields:**
  A tuple of length 1 or 2 with the table’s partition key and (if present) sort key
* **Property data_fields:**
  A tuple listing the data keys to retrieve with \_\_getitem_\_.
  If data_fields is length 0, all of the keys and values of the document will be returned as a dict.
  If data_fields is length 1, the value of that field will be returned as a string.
  If data_fields is length 2 or greater, the values in those fields will be returned as a tuple.
* **Property exclude_keys_on_read:**
  If data_fields is empty, this flag specifies whether to exclude
  the partition key (and sort key if applicable) from the output dict.

Keys are strings if the table has only a partition key, or tuples if the table has a partition key and a sort key.

```pycon
>>> from dynamodol.base import load_sample_data
>>> load_sample_data()
>>> reader = DynamoDbBaseReader()
>>> reader[('part1', '01-01')]
>>> ('a', 'bcde')
```

MAJOR TODO: boto3 for DynamoDB casts all numbers to a Decimal type. We need to add a significant amount
of mapping code to transform values between Decimal and Python int and float types when reading and writing.
This library is currently only useful for tables that exclusively use string values.

#### ItemsView

alias of `_BatchedItemsView`

#### ValuesView

alias of `_BatchedValuesView`

#### format_get_item(item)

#### format_get_key(item)

#### *static* mk_db(aws_access_key_id='', aws_secret_access_key='', aws_session_token='', region_name='', endpoint_url=<DFLT_ENDPOINT_URL unless region_name is given>)

A boto3 `dynamodb` resource.

`region_name` and `endpoint_url` are both passed when given (a local server
with a region, for instance). With neither, the resource points at a local server
(`DFLT_ENDPOINT_URL`); with a region only, boto3 picks the endpoint for that
region. `endpoint_url=None` without a region lets boto3 pick the endpoint from
its own configuration. The credentials are passed when `aws_access_key_id` is
given (with `aws_session_token` when that is given too).

### dynamodol.base.KEY_CANNOT_NAME_AN_ITEM_ERROR_CODES *= frozenset({'ValidationException'})*

Backend error codes that mean “this key cannot name an item” (wrong type, empty
string, wrong arity for the key schema): such a key is absent, not a backend failure.

### dynamodol.base.NO_SUCH_KEY_ERROR_CODES *= frozenset({'NoSuchKey'})*

Backend error codes that mean “the requested key does not exist”.

### *exception* dynamodol.base.NoSuchKeyError

Bases: [`KeyError`](https://docs.python.org/3/builtins/exceptions.html#KeyError)

### dynamodol.base.get_db(aws_access_key_id='', aws_secret_access_key='', aws_session_token='', region_name='', endpoint_url=<DFLT_ENDPOINT_URL unless region_name is given>)

A boto3 `dynamodb` resource.

`region_name` and `endpoint_url` are both passed when given (a local server
with a region, for instance). With neither, the resource points at a local server
(`DFLT_ENDPOINT_URL`); with a region only, boto3 picks the endpoint for that
region. `endpoint_url=None` without a region lets boto3 pick the endpoint from
its own configuration. The credentials are passed when `aws_access_key_id` is
given (with `aws_session_token` when that is given too).

### dynamodol.base.get_item_or_raise(table, key, k, \*, error_cls=<class 'dynamodol.base.NoSuchKeyError'>, \*\*get_item_kwargs)

`table.get_item(Key=key)`’s `Item`, raising `error_cls` only if it is absent.

Backend failures (throttling, credentials, a missing table) propagate unchanged.
A key the table’s schema rejects outright is reported absent, as before.

### dynamodol.base.is_no_such_key_error(error)

Tell whether `error` reports a missing key.

Boto/botocore carry the backend’s error code in
`error.response['Error']['Code']`. Note that exception *instances* never
have a `__name__` (that lives on the class), so testing `error.__name__`
only raises `AttributeError` and hides the error being inspected.

```pycon
>>> is_no_such_key_error(ValueError("nope"))
False
>>> from botocore.exceptions import ClientError
>>> is_no_such_key_error(
...     ClientError({"Error": {"Code": "NoSuchKey"}}, "DeleteItem")
... )
True
```

* **Return type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)

### dynamodol.base.load_sample_data()

For supporting doctests

### dynamodol.base.paginated(call, `/`, \*\*kwargs)

Yield the `Items` of a `scan`/`query` across *all* its pages.

DynamoDB returns at most ~1 MB per call and says where it stopped
(`LastEvaluatedKey`); a single call silently truncates a bigger table.

### dynamodol.base.paginated_count(call, `/`, \*\*kwargs)

The `Count` of a `Select='COUNT'` `scan`/`query` summed over all its pages.

* **Return type:**
  [`int`](https://docs.python.org/3/builtins/functions.html#int)

### dynamodol.base.raise_if_nothing_was_deleted(delete_item_response, k, \*, error_cls=<class 'dynamodol.base.NoSuchKeyError'>)

Raise `NoSuchKeyError` if a `ReturnValues='ALL_OLD'` delete removed nothing.

DynamoDB’s `DeleteItem` succeeds silently on an absent key – it never reports a
`NoSuchKey` code (that is S3’s) – so the only sign the key was missing is that
no old `Attributes` came back. `del store[missing]` must raise `KeyError`.

```pycon
>>> raise_if_nothing_was_deleted({"Attributes": {"key": "k1"}}, "k1")
>>> raise_if_nothing_was_deleted({}, "k1")
Traceback (most recent call last):
  ...
dynamodol.base.NoSuchKeyError: 'Key not found: k1'
```

### dynamodol.base.scan_items(store)

Iterate `(key, value)` pairs of a dynamodol store.

A bare dynamodol reader is read in one scan: the opt-in fast path that
`store.items()` deliberately is not, since `items()` batches `BatchGetItem`
(100 keys per call) so that it is correct under any dol wrapper. A *wrapped* store
(key codec, `filt_iter`, value codec…), or a reader subclass that overrides
`__iter__`/`__getitem__`, has its own mapping, scope and decoding,
which a free function cannot reproduce from the table: for it this is simply
`iter(store.items())`. Anything that is not a mapping raises `TypeError`.

```pycon
>>> import dynamodol
>>> dynamodol.scan_items(object())
Traceback (most recent call last):
  ...
TypeError: `scan_items` needs a dynamodol reader (bare, or wrapped with a key codec, filt_iter, value codec...), got object.
```

### dynamodol.base.scan_values(store)

Iterate the values of a dynamodol store (see `scan_items`: a wrapped store is
iterated with its own `.values()`).

### dynamodol.base.set_db_defaults(new_defaults)

Sets global defaults for dynamodol so stores can be created without explicitly passing table details every time.

* **Parameters:**
  **new_defaults** ([`dict`](https://docs.python.org/3/builtins/stdtypes.html#dict)) – 

  A dict containing one or more of the following keys
  table_name: str - The name of the table
  key_fields: Tuple - A tuple of length 1 or 2 containing the partition key and (optional) sort key for the table
  data_fields: Tuple or None - A tuple of data fields to return from queries. If data_fields is None, data
  > will be returned as dicts instead of tuples.


# _autosummary/dynamodol.partition_query.html.md

# dynamodol.partition_query

Stores for filtered data sets

### Classes

| [`DynamoDbPartitionPersister`](_autosummary/dynamodol.partition_query.html.md#dynamodol.partition_query.DynamoDbPartitionPersister)([db, table_name, ...])   |                                                                                     |
|------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------|
| [`DynamoDbPartitionReader`](_autosummary/dynamodol.partition_query.html.md#dynamodol.partition_query.DynamoDbPartitionReader)([db, table_name, ...])      | Reads from a partition of a DynamoDB table.                                         |
| [`DynamoDbPrefixReader`](_autosummary/dynamodol.partition_query.html.md#dynamodol.partition_query.DynamoDbPrefixReader)([db, table_name, ...])         | Reads from a partition of a DynamoDB table, with the sort key filtered by a prefix. |
| [`DynamoDbQueryReader`](_autosummary/dynamodol.partition_query.html.md#dynamodol.partition_query.DynamoDbQueryReader)([db, table_name, ...])          | Reads from a filtered subset of a DynamoDB table.                                   |

### Exceptions

| [`NoSuchKeyError`](_autosummary/dynamodol.partition_query.html.md#dynamodol.partition_query.NoSuchKeyError)   |    |
|-------------------------------------------------------------------|----|

### *class* dynamodol.partition_query.DynamoDbPartitionPersister(db=None, table_name=None, key_fields=None, data_fields=None, exclude_keys_on_read=True, query=None, key_query=None, attr_query=None, partition=None)

Bases: [`DynamoDbBasePersister`](_autosummary/dynamodol.base.html.md#dynamodol.base.DynamoDbBasePersister), [`DynamoDbPartitionReader`](_autosummary/dynamodol.partition_query.html.md#dynamodol.partition_query.DynamoDbPartitionReader)

### *class* dynamodol.partition_query.DynamoDbPartitionReader(db=None, table_name=None, key_fields=None, data_fields=None, exclude_keys_on_read=True, query=None, key_query=None, attr_query=None, partition=None)

Bases: [`DynamoDbQueryReader`](_autosummary/dynamodol.partition_query.html.md#dynamodol.partition_query.DynamoDbQueryReader)

Reads from a partition of a DynamoDB table.

```pycon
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
```

#### format_get_key(item)

### *class* dynamodol.partition_query.DynamoDbPrefixReader(db=None, table_name=None, key_fields=None, data_fields=None, exclude_keys_on_read=True, query=None, key_query=None, attr_query=None, partition=None, prefix='')

Bases: [`DynamoDbPartitionReader`](_autosummary/dynamodol.partition_query.html.md#dynamodol.partition_query.DynamoDbPartitionReader)

Reads from a partition of a DynamoDB table, with the sort key filtered by a prefix.

```pycon
>>> from dynamodol.base import load_sample_data
>>> load_sample_data()
>>> prefix_reader = DynamoDbPrefixReader(key_fields=('partitionkey', 'sortkey'), table_name='sorted_table', partition='part1', prefix='01')
>>> list(prefix_reader)
[('part1', '01-01'),
 ('part1', '01-02'),
 ('part1', '01-03'),
 ('part1', '01-04')]
```

#### format_get_key(item)

### *class* dynamodol.partition_query.DynamoDbQueryReader(db=None, table_name=None, key_fields=None, data_fields=None, exclude_keys_on_read=True, query=None, key_query=None, attr_query=None)

Bases: [`DynamoDbBaseReader`](_autosummary/dynamodol.base.html.md#dynamodol.base.DynamoDbBaseReader)

Reads from a filtered subset of a DynamoDB table.

Every query must include the partition key (the first key field).

```pycon
>>> from dynamodol.base import load_sample_data
>>> load_sample_data()
```

Querying on the partition key and sort key

```pycon
>>> query_reader = DynamoDbQueryReader(query={'partitionkey': 'part1', 'sortkey': '04-03'})
>>> list(query_reader)
[('part1', '04-03')]
```

Querying on a partition and arbitrary attribute key.

```pycon
>>> query_reader = DynamoDbQueryReader(query={'partitionkey': 'part1', 'data': 'a'})
>>> list(query_reader)
[('part1', '01-01'), ('part1', '01-04')]
>>> query_reader[('part1', '01-04')]
```

A more complex query. Note that numerical values and numerical comparisons are not yet supported.

```pycon
>>> query = {'partitionkey': 'part2', 'sortkey': {'$gt': '02-01'}, 'moredata': {'$contains': 'r'}}
>>> query_reader = DynamoDbQueryReader(query=query)
>>> list(query_reader)
[('part2', '03-02'), ('part2', '04-03')]
```

### *exception* dynamodol.partition_query.NoSuchKeyError

Bases: [`KeyError`](https://docs.python.org/3/builtins/exceptions.html#KeyError)


# about-this-build.html.md

# About this build

This documentation was built on **2026-12-23 15:09 UTC** from commit b1eb3ca on branch master, for **dynamodol 0.1.16** (from pyproject.toml).

#### WARNING
The documentation and the package may be misaligned:

- The documented version (0.1.16) is behind the latest release on PyPI (0.1.17): `pip install dynamodol` gives newer code than these docs describe.

## Source

|                     |                                          |
|---------------------|------------------------------------------|
| Commit              | b1eb3cab9152e20f157d366f354ecb34ca36bb3f |
| Branch              | master                                   |
| Tags at this commit | none                                     |
| Working tree        | clean                                    |
| Remote              | https://github.com/i2mint/dynamodol      |

## Continuous integration

|              |                                                                               |
|--------------|-------------------------------------------------------------------------------|
| Repository   | i2mint/dynamodol                                                              |
| Run          | 51364172938                                                                   |
| Ref          | refs/heads/master                                                             |
| Event commit | b1eb3cab9152e20f157d366f354ecb34ca36bb3f (in the history of the built commit) |

## Tools

|          |         |
|----------|---------|
| epythet  | 0.2.26  |
| Sphinx   | 9.1.1   |
| docutils | 0.22.4  |
| Python   | 3.12.16 |

## Configuration as resolved

|               |                             |
|---------------|-----------------------------|
| theme         | auto (Sphinx theme shibuya) |
| accent        | #4e6200                     |
| api_generator | autosummary                 |
| ignore        | tests/, scrap/, examples/   |
| agent_outputs | true                        |
| aggregates    | md                          |
| ai_artifacts  | true                        |

## Package on PyPI

Latest release: 0.1.17, newer than the documented version (0.1.16).

## Reproduce

```bash
git clone https://github.com/i2mint/dynamodol && cd dynamodol
git checkout b1eb3cab9152e20f157d366f354ecb34ca36bb3f
pip install "epythet==0.2.26"
epythet quickstart . --ignore tests/ scrap/ examples/
```

The same data, for machines: build_info.json (schema version 1).


