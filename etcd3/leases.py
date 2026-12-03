from typing import TYPE_CHECKING, Any, Awaitable, List, Optional, Sequence

from . import etcdrpc

if TYPE_CHECKING:
    from .async_client import AsyncMultiEndpointEtcd3Client
    from .client import MultiEndpointEtcd3Client


class Lease:
    """
    A lease.

    :ivar id: ID of the lease
    :ivar ttl: time to live for this lease
    """

    def __init__(
        self,
        lease_id: int,
        ttl: int,
        etcd_client: Optional["MultiEndpointEtcd3Client"] = None,
    ) -> None:
        self.id = lease_id
        self.ttl = ttl

        self.etcd_client = etcd_client

    @property
    def _client(self) -> "MultiEndpointEtcd3Client":
        if self.etcd_client is None:
            raise ValueError("This lease is not bound to an etcd client")
        return self.etcd_client

    def _get_lease_info(self) -> etcdrpc.LeaseTimeToLiveResponse:
        return self._client.get_lease_info(self.id)

    def revoke(self) -> None:
        """Revoke this lease."""
        self._client.revoke_lease(self.id)

    def refresh(self) -> List[etcdrpc.LeaseKeepAliveResponse]:
        """Refresh the time to live for this lease."""
        return list(self._client.refresh_lease(self.id))

    @property
    def remaining_ttl(self) -> int:
        return self._get_lease_info().TTL

    @property
    def granted_ttl(self) -> int:
        return self._get_lease_info().grantedTTL

    @property
    def keys(self) -> Sequence[bytes]:
        return self._get_lease_info().keys


class AsyncLease:
    """
    A lease of the asyncio client: :class:`Lease`, with every call awaited.

    The properties are awaited too: ``await lease.remaining_ttl``.

    :ivar id: ID of the lease
    :ivar ttl: time to live for this lease
    """

    def __init__(
        self,
        lease_id: int,
        ttl: int,
        etcd_client: Optional["AsyncMultiEndpointEtcd3Client"] = None,
    ) -> None:
        self.id = lease_id
        self.ttl = ttl

        self.etcd_client = etcd_client

    @property
    def _client(self) -> "AsyncMultiEndpointEtcd3Client":
        if self.etcd_client is None:
            raise ValueError("This lease is not bound to an etcd client")
        return self.etcd_client

    async def _get_lease_info(self) -> etcdrpc.LeaseTimeToLiveResponse:
        return await self._client.get_lease_info(self.id)

    async def revoke(self) -> None:
        """Revoke this lease."""
        await self._client.revoke_lease(self.id)

    async def refresh(self) -> List[etcdrpc.LeaseKeepAliveResponse]:
        """Refresh the time to live for this lease."""
        return [response async for response in self._client.refresh_lease(self.id)]

    @property
    def remaining_ttl(self) -> Awaitable[int]:
        return self._info_field("TTL")

    @property
    def granted_ttl(self) -> Awaitable[int]:
        return self._info_field("grantedTTL")

    @property
    def keys(self) -> Awaitable[Sequence[bytes]]:
        return self._info_field("keys")

    async def _info_field(self, name: str) -> Any:
        return getattr(await self._get_lease_info(), name)
