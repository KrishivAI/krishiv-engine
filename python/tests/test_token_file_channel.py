# SPDX-License-Identifier: Apache-2.0
"""The token-file channel builder against a gRPC server that records what each call sent."""

from __future__ import annotations

import copy
import socket
from collections.abc import Iterator
from concurrent import futures
from pathlib import Path
from typing import Any

import pytest

from krishiv.spark_connect import token_file_channel_builder

pytest.importorskip("pyspark.sql.connect.session", reason="pyspark-client is not installed")
grpc = pytest.importorskip("grpc")


class Recorder(grpc.GenericRpcHandler):
    """Refuses every call as unauthenticated and keeps its ``authorization`` values."""

    def __init__(self) -> None:
        self.seen: list[list[str]] = []

    def service(self, handler_call_details: Any) -> Any:
        sent = handler_call_details.invocation_metadata
        self.seen.append([value for key, value in sent if key == "authorization"])

        def refuse(request: Any, context: Any) -> Any:
            context.abort(grpc.StatusCode.UNAUTHENTICATED, "no")

        kind = handler_call_details.method.rsplit("/", 1)[1]
        if kind == "Stream":
            return grpc.unary_stream_rpc_method_handler(refuse)
        if kind == "Upload":
            return grpc.stream_unary_rpc_method_handler(refuse)
        return grpc.unary_unary_rpc_method_handler(refuse)


@pytest.fixture
def server() -> Iterator[tuple[str, Recorder]]:
    recorder = Recorder()
    running = grpc.server(futures.ThreadPoolExecutor(max_workers=2), handlers=[recorder])
    port = running.add_insecure_port("127.0.0.1:0")
    running.start()
    yield f"sc://127.0.0.1:{port}", recorder
    running.stop(None)


def _calls(channel: Any) -> None:
    for call in (
        lambda: channel.unary_unary("/t/Unary")(b""),
        lambda: list(channel.unary_stream("/t/Stream")(b"")),
        lambda: channel.stream_unary("/t/Upload")(iter([b""])),
    ):
        with pytest.raises(grpc.RpcError) as refused:
            call()
        assert refused.value.code() == grpc.StatusCode.UNAUTHENTICATED


def test_a_replaced_token_is_sent_and_no_call_is_repeated(
    server: tuple[str, Recorder], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url, recorder = server
    monkeypatch.delenv("SPARK_CONNECT_AUTHENTICATE_TOKEN", raising=False)
    token = tmp_path / "token"
    token.write_text("first\n")
    monkeypatch.setenv("KRISHIV_TOKEN_FILE", str(token))
    # PySpark copies the builder when a session is cloned.
    channel = copy.deepcopy(token_file_channel_builder(url)).toChannel()

    _calls(channel)
    token.write_text("second\n")
    _calls(channel)

    assert recorder.seen == [["Bearer first"]] * 3 + [["Bearer second"]] * 3


@pytest.mark.parametrize(
    ("url", "environment"),
    [
        ("sc://localhost:1/;token=inline", None),
        ("sc://localhost:1/;Authorization=inline", None),
        ("sc://localhost:1", "inline"),
        ("sc://example.invalid:1", None),
    ],
)
def test_a_second_credential_or_clear_text_is_refused(
    url: str, environment: str | None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if environment is None:
        monkeypatch.delenv("SPARK_CONNECT_AUTHENTICATE_TOKEN", raising=False)
    else:
        monkeypatch.setenv("SPARK_CONNECT_AUTHENTICATE_TOKEN", environment)
    token = tmp_path / "token"
    token.write_text("secret")
    with pytest.raises(ValueError, match=r"token file|use_ssl") as refused:
        token_file_channel_builder(url, token)
    assert "secret" not in str(refused.value)
    assert "inline" not in str(refused.value)


@pytest.mark.parametrize("content", ["", "  \n", "two words", "line\nbreak", "tök"])
def test_a_file_without_one_token_is_refused_without_its_content(
    content: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("SPARK_CONNECT_AUTHENTICATE_TOKEN", raising=False)
    token = tmp_path / "token"
    token.write_text(content, encoding="utf-8")
    with pytest.raises(ValueError, match="printable ASCII") as refused:
        token_file_channel_builder("sc://localhost:1", token)
    for word in content.split():
        assert word not in str(refused.value).replace("printable", "").replace("one token", "")


def test_a_plaintext_channel_does_not_use_the_http_proxy(
    server: tuple[str, Recorder], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url, recorder = server
    monkeypatch.delenv("SPARK_CONNECT_AUTHENTICATE_TOKEN", raising=False)
    for name in ("no_proxy", "NO_PROXY", "no_grpc_proxy", "grpc_proxy", "https_proxy"):
        monkeypatch.delenv(name, raising=False)
    token = tmp_path / "token"
    token.write_text("secret")
    with socket.create_server(("127.0.0.1", 0)) as proxy:
        proxy.setblocking(False)
        monkeypatch.setenv("http_proxy", f"http://127.0.0.1:{proxy.getsockname()[1]}")
        _calls(token_file_channel_builder(url, token).toChannel())
        # A connection to the proxy would wait here to be accepted.
        with pytest.raises(BlockingIOError):
            proxy.accept()
    assert recorder.seen == [["Bearer secret"]] * 3


def test_a_token_file_over_the_size_limit_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SPARK_CONNECT_AUTHENTICATE_TOKEN", raising=False)
    token = tmp_path / "token"
    token.write_text("a" * (64 * 1024 + 1))
    with pytest.raises(ValueError, match="larger than"):
        token_file_channel_builder("sc://localhost:1", token)
