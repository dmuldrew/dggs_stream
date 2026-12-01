"""Native library discovery must not honor the retired environment prefix."""

import pytest

from dggs_stream import _native


def test_native_library_override(monkeypatch, tmp_path):
    old = tmp_path / "legacy-library"
    new = tmp_path / "canonical-library"
    old.touch()
    new.touch()
    monkeypatch.setattr(_native, "__file__", str(tmp_path / "a" / "b" / "c" / "d" / "_native.py"))
    monkeypatch.delenv("DGGS_STREAM_PYTHON_LIB", raising=False)
    monkeypatch.setenv("RASTER_H3_PYTHON_LIB", str(old))
    with pytest.raises(RuntimeError, match="DGGS_STREAM_PYTHON_LIB"):
        _native._find_native_library()
    monkeypatch.setenv("DGGS_STREAM_PYTHON_LIB", str(new))
    assert _native._find_native_library() == str(new)
    monkeypatch.setenv("DGGS_STREAM_PYTHON_LIB", "")
    with pytest.raises(RuntimeError, match="DGGS_STREAM_PYTHON_LIB"):
        _native._find_native_library()
