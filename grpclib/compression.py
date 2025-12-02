import abc
import gzip

from typing import Dict, Optional, Sequence, Tuple, Union


IDENTITY = 'identity'


class CompressorBase(abc.ABC):
    __grpc_encoding__: str

    @abc.abstractmethod
    def compress(self, data: bytes) -> bytes:
        pass

    @abc.abstractmethod
    def decompress(self, data: bytes) -> bytes:
        pass


class GzipCompressor(CompressorBase):
    __grpc_encoding__ = 'gzip'

    def compress(self, data: bytes) -> bytes:
        return gzip.compress(data)

    def decompress(self, data: bytes) -> bytes:
        return gzip.decompress(data)


GZIP = GzipCompressor()

_REGISTERED_COMPRESSORS: Dict[str, CompressorBase] = {
    GZIP.__grpc_encoding__: GZIP,
}

CompressionLike = Union[str, CompressorBase]
DEFAULT_ENCODINGS: Tuple[str, ...] = (IDENTITY, GZIP.__grpc_encoding__)


def _normalize_name(value: CompressionLike) -> str:
    if isinstance(value, CompressorBase):
        return value.__grpc_encoding__.lower()
    return str(value).lower()


def normalize_compression(
    value: Optional[CompressionLike],
) -> Optional[CompressorBase]:
    if value is None:
        return None
    if isinstance(value, CompressorBase):
        if value.__grpc_encoding__ == IDENTITY:
            return None
        return value

    name = _normalize_name(value)
    if name == IDENTITY:
        return None
    try:
        return _REGISTERED_COMPRESSORS[name]
    except KeyError as err:
        raise ValueError('Unsupported compression: {!r}'.format(value)) from err


def normalize_compression_names(
    values: Optional[Sequence[CompressionLike]],
    *,
    default: Sequence[str] = DEFAULT_ENCODINGS,
) -> Tuple[str, ...]:
    if values is None:
        selected = list(default)
    else:
        selected = [_normalize_name(value) for value in values]

    normalized = []
    seen = set()
    for name in selected:
        if name == IDENTITY:
            canonical = IDENTITY
        elif name in _REGISTERED_COMPRESSORS:
            canonical = name
        else:
            raise ValueError('Unsupported compression: {!r}'.format(name))
        if canonical not in seen:
            normalized.append(canonical)
            seen.add(canonical)

    if IDENTITY not in seen:
        normalized.insert(0, IDENTITY)

    return tuple(normalized)


def compression_header(names: Sequence[str]) -> Optional[str]:
    if not names:
        return None
    return ','.join(names)


def parse_compression_header(value: Optional[str]) -> Tuple[str, ...]:
    if value is None:
        return (IDENTITY,)

    parts = []
    for item in value.split(','):
        name = item.strip().lower()
        if name:
            parts.append(name)

    if not parts:
        parts = [IDENTITY]
    elif IDENTITY not in parts:
        parts.append(IDENTITY)

    # preserve order while removing duplicates
    ordered = list(dict.fromkeys(parts))
    return tuple(ordered)


def get_registered_compressor(name: str) -> CompressorBase:
    return _REGISTERED_COMPRESSORS[name]


__all__ = (
    'IDENTITY',
    'DEFAULT_ENCODINGS',
    'CompressorBase',
    'GzipCompressor',
    'GZIP',
    'CompressionLike',
    'normalize_compression',
    'normalize_compression_names',
    'compression_header',
    'parse_compression_header',
    'get_registered_compressor',
)
