"""Stable error codes and exception hierarchy for PipeWire."""

from __future__ import annotations


class PipeWireError(Exception):
    """Base error with a stable machine-readable code and WebSocket/HTTP mapping."""

    code: str = "internal_error"
    close_code: int = 1011
    http_status: int = 500

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        close_code: int | None = None,
        http_status: int | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        if code is not None:
            self.code = code
        if close_code is not None:
            self.close_code = close_code
        if http_status is not None:
            self.http_status = http_status

    def to_dict(self) -> dict[str, str]:
        return {"code": self.code, "message": self.message}


class PipelineError(PipeWireError):
    """Error occurring during stream validation, compression, or delivery."""

    code = "pipeline_error"
    close_code = 4000
    http_status = 400


class MalformedFrameError(PipelineError):
    code = "malformed_frame"
    close_code = 4001


class FrameTooLargeError(PipelineError):
    code = "frame_too_large"
    close_code = 1009
    http_status = 413


class SequenceGapError(PipelineError):
    code = "sequence_gap"
    close_code = 4002


class DuplicateChunkError(PipelineError):
    code = "duplicate_chunk"
    close_code = 4003


class ChecksumMismatchError(PipelineError):
    code = "checksum_mismatch"
    close_code = 4004


class SizeMismatchError(PipelineError):
    code = "size_mismatch"
    close_code = 4005


class DigestMismatchError(PipelineError):
    code = "digest_mismatch"
    close_code = 4006


class StreamTooLargeError(PipelineError):
    code = "stream_too_large"
    close_code = 1009
    http_status = 413


class InvalidCodecError(PipelineError):
    code = "invalid_codec"
    close_code = 4007
    http_status = 400


class CompressionError(PipelineError):
    code = "compression_error"
    close_code = 4008
    http_status = 500


class TruncatedStreamError(PipelineError):
    code = "truncated_stream"
    close_code = 4009


class ProducerDisconnectedError(PipelineError):
    code = "producer_disconnected"
    close_code = 4010


class ProducerIdleTimeoutError(PipelineError):
    code = "producer_idle_timeout"
    close_code = 4011


class ConsumerWaitTimeoutError(PipelineError):
    code = "consumer_wait_timeout"
    close_code = 4012


class SlowConsumerError(PipelineError):
    code = "slow_consumer"
    close_code = 1013


class CancelledByUserError(PipelineError):
    code = "cancelled_by_user"
    close_code = 4020


class CancelledByProducerError(PipelineError):
    code = "cancelled_by_producer"
    close_code = 4021


class ServerShutdownError(PipelineError):
    code = "server_shutdown"
    close_code = 1001
    http_status = 503


# Stream / manager lifecycle errors
class StreamNotFoundError(PipeWireError):
    code = "stream_not_found"
    close_code = 4040
    http_status = 404


class UnauthorizedError(PipeWireError):
    code = "unauthorized"
    close_code = 1008
    http_status = 401


class InvalidStateError(PipeWireError):
    code = "invalid_state"
    close_code = 4041
    http_status = 409


class StreamAlreadyStartedError(PipeWireError):
    code = "stream_already_started"
    close_code = 4042
    http_status = 409


class ProducerAlreadyConnectedError(PipeWireError):
    code = "producer_already_connected"
    close_code = 4043
    http_status = 409


class TooManyStreamsError(PipeWireError):
    code = "too_many_streams"
    close_code = 1013
    http_status = 429


class TooManyConsumersError(PipeWireError):
    code = "too_many_consumers"
    close_code = 1013
    http_status = 429


class ServiceUnavailableError(PipeWireError):
    code = "service_unavailable"
    close_code = 1001
    http_status = 503
