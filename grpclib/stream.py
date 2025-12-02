import abc
import struct

from typing import Type, TypeVar, Optional, AsyncIterator, TYPE_CHECKING, cast

if TYPE_CHECKING:
    from .protocol import Stream
    from .encoding.base import CodecBase
    from .compression import CompressorBase


_SendType = TypeVar('_SendType')
_RecvType = TypeVar('_RecvType')


async def recv_message(
    stream: 'Stream',
    codec: 'CodecBase',
    message_type: Type[_RecvType],
    *,
    compressor: Optional['CompressorBase'] = None,
) -> Optional[_RecvType]:
    meta = await stream.recv_data(5)
    if not meta:
        return None

    compressed_flag = struct.unpack('?', meta[:1])[0]
    if compressed_flag:
        if compressor is None:
            raise RuntimeError('Compressed message received without a '
                               'configured compressor')
        message_bin = compressor.decompress(message_bin)

    message_len = struct.unpack('>I', meta[1:])[0]
    message_bin = await stream.recv_data(message_len)
    assert len(message_bin) == message_len, \
        '{} != {}'.format(len(message_bin), message_len)
    message = codec.decode(message_bin, message_type)
    return cast(_RecvType, message)


async def send_message(
    stream: 'Stream',
    codec: 'CodecBase',
    message: _SendType,
    message_type: Type[_SendType],
    *,
    compressor: Optional['CompressorBase'] = None,
    end: bool = False,
) -> None:
    reply_bin = codec.encode(message, message_type)
    if compressor is not None:
        payload = compressor.compress(reply_bin)
        compressed_flag = True
    else:
        payload = reply_bin
        compressed_flag = False
    reply_data = (struct.pack('?', compressed_flag)
                  + struct.pack('>I', len(payload))
                  + payload)
    await stream.send_data(reply_data, end_stream=end)


class StreamIterator(AsyncIterator[_RecvType], metaclass=abc.ABCMeta):

    @abc.abstractmethod
    async def recv_message(self) -> Optional[_RecvType]:
        pass

    def __aiter__(self) -> AsyncIterator[_RecvType]:
        return self

    async def __anext__(self) -> _RecvType:
        message = await self.recv_message()
        if message is None:
            raise StopAsyncIteration()
        else:
            return message
