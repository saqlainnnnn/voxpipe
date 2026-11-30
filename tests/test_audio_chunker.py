import pytest

from voxpipe.audio import AudioChunker


def test_emits_only_complete_chunks_and_keeps_the_remainder() -> None:
    chunker = AudioChunker(4)
    assert chunker.push(b"ab") == []
    assert chunker.push(b"cdefghij") == [b"abcd", b"efgh"]
    assert chunker.flush(pad=False) == b"ij"


def test_exact_multiple_leaves_nothing_behind() -> None:
    chunker = AudioChunker(4)
    assert chunker.push(b"12345678") == [b"1234", b"5678"]
    assert chunker.flush() is None


def test_flush_pads_with_silence_by_default() -> None:
    chunker = AudioChunker(6)
    chunker.push(b"ab")
    assert chunker.flush() == b"ab\x00\x00\x00\x00"
    assert chunker.flush() is None  # flush empties the buffer


def test_reset_drops_the_remainder() -> None:
    chunker = AudioChunker(4)
    chunker.push(b"ab")
    chunker.reset()
    assert chunker.push(b"cdef") == [b"cdef"]


@pytest.mark.parametrize("size", [0, -2, 3])
def test_chunk_size_must_be_a_positive_whole_number_of_samples(size: int) -> None:
    with pytest.raises(ValueError):
        AudioChunker(size)
