# python3-etcd3

A Python client library for etcd version 3, modernized for Python 3.8+.

## About This Project

**This project is a Python 3 modernization of [kragniz/python-etcd3](https://github.com/kragniz/python-etcd3).** 

The original project has not been actively maintained and had compatibility issues with newer Python versions and gRPC. This fork provides:

- **Python 3.8+ compatibility** (removed Python 2 support)
- **Modern Python syntax** with complete type annotations (ships `py.typed`, checked with `mypy --strict`), including typed gRPC stubs
- **Updated gRPC compatibility** for newer versions
- **Regenerated protobuf bindings** for protobuf 5.29+ — fixes `TypeError: Descriptors cannot be created directly` raised by the original package with newer protobuf
- **Modern packaging** with pyproject.toml
- **Code quality improvements** with ruff formatting

**Credit**: All core functionality and original implementation credit goes to [Louis Taylor](https://github.com/kragniz) and the original contributors of python-etcd3.

## Features

- Full etcd3 API support via gRPC
- asyncio client with the same API (`etcd3.async_client()`)
- Distributed locking
- Key watching capabilities
- Lease management
- Transaction support
- Cluster management

## Installation

```bash
pip install python3-etcd3
```

## Quick Start

```python
import etcd3

etcd = etcd3.client()

# Put a key
etcd.put('key', 'value')

# Get a key
value, metadata = etcd.get('key')
print(value)

# Watch for changes
watch_iterator, cancel = etcd.watch('key')
for event in watch_iterator:
    print(event)
```

## asyncio

`etcd3.async_client()` returns an asyncio client, built on `grpc.aio`, with the same methods and arguments as the sync client: calls are awaited, and what the sync client returns as an iterator is an async iterator.

```python
import asyncio
import etcd3

async def main():
    etcd = await etcd3.async_client()

    await etcd.put('key', 'value')
    value, metadata = await etcd.get('key')

    async for value, metadata in etcd.get_prefix('/config/'):
        print(value)

    # Watch for changes; cancel() is not awaited
    events, cancel = await etcd.watch('key')
    await etcd.put('key', 'new value')
    async for event in events:
        print(event)
        cancel()

    # Callbacks may be plain or coroutine functions; they run on the event
    # loop, one at a time, and must not block it
    async def on_change(response):
        print(response.events)

    watch_id = await etcd.add_watch_callback('key', on_change)
    etcd.cancel_watch(watch_id)

    async with etcd.lock('my-lock', ttl=10, timeout=5):
        ...

    lease = await etcd.lease(10)
    await etcd.put('ephemeral', 'value', lease=lease)
    print(await lease.remaining_ttl)

    await etcd.close()

asyncio.run(main())
```

A client belongs to the event loop it is first used in: use it from that loop only. Watches reconnect and resume as in the sync client.

## Requirements

- Python 3.8+
- grpcio >= 1.32
- protobuf >= 5.29

## Contributing

This project focuses on maintaining Python 3 compatibility and modern Python practices. For major feature additions, please consider contributing to the [original project](https://github.com/kragniz/python-etcd3) first.

## License

Apache License 2.0 (same as original project)