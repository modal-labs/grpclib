import pytest

from conn import ClientServer
from dummy_pb2 import DummyRequest, DummyReply
from dummy_grpc import DummyServiceBase, DummyServiceStub


class CompressionService(DummyServiceBase):

    def __init__(self):
        self.requests = []

    async def UnaryUnary(self, stream):
        message = await stream.recv_message()
        self.requests.append(message)
        await stream.send_message(DummyReply(value='pong'))


@pytest.mark.asyncio
async def test_server_handles_gzip_requests():
    ctx = ClientServer(
        CompressionService,
        DummyServiceStub,
        channel_kwargs={'compression': 'gzip'},
    )
    async with ctx as (handler, stub):
        reply = await stub.UnaryUnary(DummyRequest(value='ping'))
        assert reply == DummyReply(value='pong')
        assert handler.requests == [DummyRequest(value='ping')]


@pytest.mark.asyncio
async def test_server_uses_gzip_responses():
    ctx = ClientServer(
        CompressionService,
        DummyServiceStub,
        server_kwargs={'compression': 'gzip'},
    )
    async with ctx as (_, stub):
        async with stub.UnaryUnary.open() as stream:
            await stream.send_message(DummyRequest(value='ping'), end=True)
            await stream.recv_initial_metadata()
            assert stream._response_compressor is not None
            assert stream._response_compressor.__grpc_encoding__ == 'gzip'
            reply = await stream.recv_message()
        assert reply == DummyReply(value='pong')


@pytest.mark.asyncio
async def test_server_respects_client_accept_encoding():
    ctx = ClientServer(
        CompressionService,
        DummyServiceStub,
        server_kwargs={'compression': 'gzip'},
        channel_kwargs={'accept_encoding': ['identity']},
    )
    async with ctx as (_, stub):
        async with stub.UnaryUnary.open() as stream:
            await stream.send_message(DummyRequest(value='ping'), end=True)
            await stream.recv_initial_metadata()
            assert stream._response_compressor is None
            reply = await stream.recv_message()
        assert reply == DummyReply(value='pong')
